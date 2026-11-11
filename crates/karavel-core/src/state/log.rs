//! The durable log and snapshots on RocksDB (ARCHITECTURE.md §4
//! "Durability", "Snapshots are log compaction").
//!
//! The log is a sequence of *proposed batches*: exactly what `apply` sees,
//! conflicts included, so a replay produces the same results and the same
//! state (§4 "pure function of the log"). Each batch is one frame, one
//! RocksDB write with `sync = true`, performed before the batch is
//! applied, so a write is visible and acknowledged only once it is
//! durable. One fsync per batch is the group commit. Everything that is
//! historically hard about a write-ahead log — torn writes, fsync error
//! semantics, directory durability, recovery of a half-written tail — is
//! RocksDB's, not ours; this module only decides what goes in it.
//!
//! Column families: `log` (frame sequence number → frame), `meta` (the
//! current snapshot's index), and one `snap-<index>` per snapshot holding
//! the live object set at that index, written by a reader under an epoch
//! pin while the applier keeps going. Frames at or below the newest
//! snapshot are deleted. Recovery loads the newest snapshot, replays every
//! frame above its index, and checks that each frame's recorded start
//! index is where the machine is: a restart is a determinism check of the
//! log against itself.

use super::index::Key;
use super::machine::{ApplyError, Machine, MachineOpts, Op, Reader};
use bytes::Bytes;
use rocksdb::{
    ColumnFamilyDescriptor, DBWithThreadMode, IteratorMode, MultiThreaded, Options, WriteBatch,
    WriteOptions,
};
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

/// The database type the log, the snapshots and the replicated log
/// (`karavel-repl`) live in.
pub type Db = DBWithThreadMode<MultiThreaded>;

const CF_LOG: &str = "log";
const CF_META: &str = "meta";
const SNAP_PREFIX: &str = "snap-";
const META_SNAPSHOT: &[u8] = b"snapshot";
const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

#[derive(Clone, Debug)]
pub struct LogOpts {
    pub dir: PathBuf,
    /// Sync the WAL on every frame. Off only for experiments that want to
    /// measure what durability costs; never for a benchmark run.
    pub fsync: bool,
}

impl LogOpts {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        LogOpts {
            dir: dir.into(),
            fsync: true,
        }
    }
}

#[derive(Default)]
pub struct LogStats {
    pub frames: AtomicU64,
    pub bytes: AtomicU64,
    /// Time in the synced write, which is where the fsync is.
    pub write_ns_total: AtomicU64,
    pub write_ns_max: AtomicU64,
}

/// What the snapshot thread and `Store::snapshot` need: the database.
#[derive(Clone)]
pub struct LogHandle {
    db: Arc<Db>,
}

impl LogHandle {
    /// A consistent copy of the database at this moment (hard links to
    /// the immutable files, a copy of the live ones), which `recover` can
    /// open as an independent replica: the follower-catch-up primitive
    /// (ARCHITECTURE.md §4) and the soak harness's replica check.
    pub fn checkpoint(&self, dir: &std::path::Path) -> io::Result<()> {
        if dir.exists() {
            std::fs::remove_dir_all(dir)?;
        }
        rocksdb::checkpoint::Checkpoint::new(&self.db)
            .map_err(db_err)?
            .create_checkpoint(dir)
            .map_err(db_err)
    }
}

/// The append side. Owned by the applier thread.
pub struct Log {
    db: Arc<Db>,
    next_seq: u64,
    write_opts: WriteOptions,
    buf: Vec<u8>,
    pub stats: Arc<LogStats>,
}

pub fn db_err(e: rocksdb::Error) -> io::Error {
    io::Error::other(e.to_string())
}

fn bad(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn snap_cf(index: u64) -> String {
    format!("{SNAP_PREFIX}{index:020}")
}

/// Options for the database and each of its column families.
pub fn db_options() -> Options {
    let mut o = Options::default();
    o.create_if_missing(true);
    o.create_missing_column_families(true);
    o.set_compression_type(rocksdb::DBCompressionType::None);
    // Frames are a few KB to a few MB; snapshots stream hundreds of MB.
    o.set_write_buffer_size(128 << 20);
    o.set_max_background_jobs(2);
    o
}

fn open(opts: &LogOpts) -> io::Result<Arc<Db>> {
    std::fs::create_dir_all(&opts.dir)?;
    let o = db_options();
    let mut cfs: Vec<String> = Db::list_cf(&o, &opts.dir).unwrap_or_default();
    for name in [CF_LOG, CF_META] {
        if !cfs.iter().any(|c| c == name) {
            cfs.push(name.to_string());
        }
    }
    let descs: Vec<ColumnFamilyDescriptor> = cfs
        .iter()
        .map(|c| ColumnFamilyDescriptor::new(c, db_options()))
        .collect();
    Db::open_cf_descriptors(&o, &opts.dir, descs)
        .map(Arc::new)
        .map_err(db_err)
}

impl Log {
    /// Write one batch, which `apply` will see starting at log index
    /// `start`, and make it durable. Returns once it is. An error means
    /// the write may or may not be on disk: the caller must not apply
    /// the batch, and should not keep going (RocksDB stops accepting
    /// writes after a sync failure for the same reason).
    pub fn append(&mut self, start: u64, ops: &[Op]) -> io::Result<()> {
        self.buf.clear();
        self.buf.extend_from_slice(&start.to_le_bytes());
        encode_ops(&mut self.buf, ops);
        let cf = self.db.cf_handle(CF_LOG).expect("log cf");
        let t = Instant::now();
        self.db
            .put_cf_opt(
                &cf,
                self.next_seq.to_be_bytes(),
                &self.buf,
                &self.write_opts,
            )
            .map_err(db_err)?;
        let ns = t.elapsed().as_nanos() as u64;
        self.next_seq += 1;
        self.stats.write_ns_total.fetch_add(ns, Relaxed);
        self.stats.write_ns_max.fetch_max(ns, Relaxed);
        self.stats.frames.fetch_add(1, Relaxed);
        self.stats.bytes.fetch_add(self.buf.len() as u64, Relaxed);
        Ok(())
    }

    pub fn handle(&self) -> LogHandle {
        LogHandle {
            db: self.db.clone(),
        }
    }
}

/// A batch as bytes: what a log frame holds after its start index, and
/// what a replicated log entry carries.
pub fn encode_ops(buf: &mut Vec<u8>, ops: &[Op]) {
    buf.extend_from_slice(&(ops.len() as u32).to_le_bytes());
    for op in ops {
        encode_op(buf, op);
    }
}

/// The inverse of [`encode_ops`].
pub fn decode_ops(payload: &[u8]) -> io::Result<Vec<Op>> {
    let mut c = Cursor(payload);
    let ops = decode_ops_at(&mut c)?;
    if !c.0.is_empty() {
        return Err(bad("batch has trailing bytes"));
    }
    Ok(ops)
}

fn encode_op(buf: &mut Vec<u8>, op: &Op) {
    let (tag, key, expected, bytes) = match op {
        Op::Put {
            key,
            expected_rv,
            bytes,
        } => (OP_PUT, key, expected_rv, Some(bytes)),
        Op::Delete { key, expected_rv } => (OP_DELETE, key, expected_rv, None),
    };
    buf.push(tag);
    buf.push(key.kind);
    match expected {
        None => buf.push(0),
        Some(rv) => {
            buf.push(1);
            buf.extend_from_slice(&rv.to_le_bytes());
        }
    }
    buf.extend_from_slice(&(key.ns.len() as u16).to_le_bytes());
    buf.extend_from_slice(&(key.name.len() as u16).to_le_bytes());
    buf.extend_from_slice(key.ns.as_bytes());
    buf.extend_from_slice(key.name.as_bytes());
    if let Some(b) = bytes {
        buf.extend_from_slice(&(b.len() as u32).to_le_bytes());
        buf.extend_from_slice(b);
    }
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
        if self.0.len() < n {
            return Err(bad("frame truncated"));
        }
        let (h, t) = self.0.split_at(n);
        self.0 = t;
        Ok(h)
    }
    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> io::Result<u16> {
        Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn str(&mut self, n: usize) -> io::Result<Arc<str>> {
        std::str::from_utf8(self.take(n)?)
            .map(Arc::from)
            .map_err(|_| bad("utf8"))
    }
}

/// The start index of a frame, without decoding its operations.
fn frame_start(payload: &[u8]) -> io::Result<u64> {
    Cursor(payload).u64()
}

fn decode_frame(payload: &[u8]) -> io::Result<(u64, Vec<Op>)> {
    let mut c = Cursor(payload);
    let start = c.u64()?;
    let ops = decode_ops_at(&mut c)?;
    if !c.0.is_empty() {
        return Err(bad("frame has trailing bytes"));
    }
    Ok((start, ops))
}

fn decode_ops_at(c: &mut Cursor<'_>) -> io::Result<Vec<Op>> {
    let n = c.u32()? as usize;
    let mut ops = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let tag = c.u8()?;
        let kind = c.u8()?;
        let expected_rv = match c.u8()? {
            0 => None,
            1 => Some(c.u64()?),
            _ => return Err(bad("expected flag")),
        };
        let ns_len = c.u16()? as usize;
        let name_len = c.u16()? as usize;
        let ns = c.str(ns_len)?;
        let name = c.str(name_len)?;
        let key = Key { kind, ns, name };
        ops.push(match tag {
            OP_PUT => {
                let len = c.u32()? as usize;
                Op::Put {
                    key,
                    expected_rv,
                    bytes: Bytes::copy_from_slice(c.take(len)?),
                }
            }
            OP_DELETE => Op::Delete { key, expected_rv },
            _ => return Err(bad("op tag")),
        });
    }
    Ok(ops)
}

fn seq_of(key: &[u8]) -> io::Result<u64> {
    key.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| bad("log key"))
}

#[derive(Debug, Clone)]
pub struct SnapshotReport {
    pub index: u64,
    pub objects: u64,
    pub object_bytes: u64,
    pub frames_removed: u64,
    pub elapsed: std::time::Duration,
}

/// Write the live object set at the reader's current published index as
/// a new snapshot, make it current, then delete the frames and older
/// snapshots it makes redundant. Holds an epoch pin for the scan: the
/// applier keeps going, slots retired meanwhile are reclaimed once this
/// returns.
pub fn snapshot(h: &LogHandle, reader: &Reader) -> io::Result<SnapshotReport> {
    let t0 = Instant::now();
    let db = &h.db;
    let g = reader.pin();
    let snap = reader.snapshot();
    let index = snap.index;
    let name = snap_cf(index);
    // A crash during an earlier attempt at this same index leaves a
    // partial family behind; start over.
    if db.cf_handle(&name).is_some() {
        db.drop_cf(&name).map_err(db_err)?;
    }
    db.create_cf(&name, &db_options()).map_err(db_err)?;
    let (count, bytes, _) = write_object_set(db, &name, reader, snap)?;
    drop(g);
    let unsynced = WriteOptions::default();
    // Making it current is the one synced write; the WAL sync covers
    // everything written before it.
    let meta = db.cf_handle(CF_META).expect("meta cf");
    let mut synced = WriteOptions::default();
    synced.set_sync(true);
    db.put_cf_opt(&meta, META_SNAPSHOT, index.to_le_bytes(), &synced)
        .map_err(db_err)?;
    // Older snapshots.
    for other in snapshot_families(db) {
        if other != index {
            db.drop_cf(&snap_cf(other)).map_err(db_err)?;
        }
    }
    // Frames at or below the snapshot. Frames are in sequence order with
    // nondecreasing start indexes, so stop at the first one above.
    let log = db.cf_handle(CF_LOG).expect("log cf");
    let mut first: Option<Vec<u8>> = None;
    let mut last: Option<Vec<u8>> = None;
    let mut removed = 0u64;
    for item in db.iterator_cf(&log, IteratorMode::Start) {
        let (k, v) = item.map_err(db_err)?;
        if frame_start(&v)? > index {
            break;
        }
        if first.is_none() {
            first = Some(k.to_vec());
        }
        last = Some(k.to_vec());
        removed += 1;
    }
    if let (Some(f), Some(l)) = (first, last) {
        let mut end = seq_of(&l)?;
        end += 1;
        let mut b = WriteBatch::default();
        b.delete_range_cf(&log, f, end.to_be_bytes().to_vec());
        db.write_opt(b, &unsynced).map_err(db_err)?;
    }
    Ok(SnapshotReport {
        index,
        objects: count,
        object_bytes: bytes,
        frames_removed: removed,
        elapsed: t0.elapsed(),
    })
}

/// Write the live object set of `snap` into the (existing, empty) column
/// family `cf_name`, unsynced: key `kind, ns_len, ns, name`, value
/// `rv, bytes`. The caller holds an epoch pin taken before it loaded
/// `snap`. Returns (objects, object bytes, the set's digest as
/// `Machine::digest` sums it, from the bytes written).
pub fn write_object_set(
    db: &Db,
    cf_name: &str,
    reader: &Reader,
    snap: super::index::Snap,
) -> io::Result<(u64, u64, u128)> {
    let cf = db.cf_handle(cf_name).ok_or_else(|| bad("no such family"))?;
    let unsynced = WriteOptions::default();
    let mut batch = WriteBatch::default();
    let mut batch_bytes = 0usize;
    let mut count = 0u64;
    let mut bytes = 0u64;
    let mut digest = 0u128;
    let mut key = Vec::with_capacity(256);
    let mut val = Vec::with_capacity(1 << 14);
    let mut err: Option<io::Error> = None;
    reader.scan_at(snap, |ik, b, rv| {
        if err.is_some() {
            return;
        }
        let ns = reader.interner.resolve(ik.ns).unwrap_or_default();
        let nm = reader.interner.resolve(ik.name).unwrap_or_default();
        key.clear();
        key.push(ik.kind);
        key.extend_from_slice(&(ns.len() as u16).to_le_bytes());
        key.extend_from_slice(ns.as_bytes());
        key.extend_from_slice(nm.as_bytes());
        val.clear();
        val.extend_from_slice(&rv.to_le_bytes());
        val.extend_from_slice(b);
        batch.put_cf(&cf, &key, &val);
        batch_bytes += key.len() + val.len();
        count += 1;
        bytes += b.len() as u64;
        digest = digest.wrapping_add(super::machine::object_digest(ik.kind, &ns, &nm, rv, b));
        if batch_bytes >= 8 << 20 {
            let full = std::mem::take(&mut batch);
            batch_bytes = 0;
            if let Err(e) = db.write_opt(full, &unsynced) {
                err = Some(db_err(e));
            }
        }
    });
    if let Some(e) = err {
        return Err(e);
    }
    db.write_opt(batch, &unsynced).map_err(db_err)?;
    Ok((count, bytes, digest))
}

/// Load one object of an object set (a key and value as
/// [`write_object_set`] wrote them) into a machine at its version.
pub fn load_object(m: &mut Machine, k: &[u8], v: &[u8]) -> io::Result<()> {
    let mut c = Cursor(k);
    let kind = c.u8()?;
    let ns_len = c.u16()? as usize;
    let ns = c.str(ns_len)?;
    let name: Arc<str> = std::str::from_utf8(c.0)
        .map(Arc::from)
        .map_err(|_| bad("utf8"))?;
    let mut vc = Cursor(v);
    let rv = vc.u64()?;
    m.load(&Key { kind, ns, name }, rv, vc.0)
        .map_err(|e| bad(format!("snapshot load: {e:?}")))
}

fn snapshot_families(db: &Db) -> Vec<u64> {
    let o = db_options();
    Db::list_cf(&o, db.path())
        .unwrap_or_default()
        .iter()
        .filter_map(|c| c.strip_prefix(SNAP_PREFIX)?.parse().ok())
        .collect()
}

/// The family prefix of an object set exported for import into a
/// replicated store ([`export_for_import`]).
pub const IMPORT_PREFIX: &str = "import-";

/// Whether the database at `dir` holds a store in this module's format
/// (the single-node log), whatever else it holds.
pub fn is_single_node_store(dir: &std::path::Path) -> bool {
    Db::list_cf(&db_options(), dir)
        .unwrap_or_default()
        .iter()
        .any(|c| c == CF_LOG)
}

/// For a single-node store that is to become the first replica of a
/// replicated one (`karavel-repl`): recover it, and write its live
/// object set (keys, versions, bytes, as [`write_object_set`] writes
/// them) into a family of its own, `import-<index>`, synced. Returns the
/// log index the store was at and the family's name; the log and the
/// snapshot it was recovered from are left as they were, so this can be
/// run again from the start after a crash. `None` if `dir` holds no
/// single-node store.
pub fn export_for_import(
    dir: &std::path::Path,
    mut opts: MachineOpts,
) -> io::Result<Option<(u64, String)>> {
    if !is_single_node_store(dir) {
        return Ok(None);
    }
    opts.arena.shared = false;
    let (m, reader, log, _) = recover(LogOpts::new(dir), opts)?;
    let db = &log.db;
    let index = m.applied_index();
    let name = format!("{IMPORT_PREFIX}{index:020}");
    for old in Db::list_cf(&db_options(), dir).unwrap_or_default() {
        if old.starts_with(IMPORT_PREFIX) {
            db.drop_cf(&old).map_err(db_err)?;
        }
    }
    db.create_cf(&name, &db_options()).map_err(db_err)?;
    {
        let _g = reader.pin();
        write_object_set(db, &name, &reader, reader.snapshot())?;
    }
    db.flush_wal(true).map_err(db_err)?;
    Ok(Some((index, name)))
}

/// Remove what a single-node store kept in `db` (its log, its meta, its
/// snapshots, an exported object set), once a replicated store has taken
/// its contents over. The replicated store's own families, snapshots
/// included (`snap-<index>-<n>`), are not touched.
pub fn drop_single_node_store(db: &Db) -> io::Result<()> {
    for cf in Db::list_cf(&db_options(), db.path()).unwrap_or_default() {
        let old_snapshot = cf
            .strip_prefix(SNAP_PREFIX)
            .is_some_and(|i| i.parse::<u64>().is_ok());
        if cf == CF_LOG || cf == CF_META || cf.starts_with(IMPORT_PREFIX) || old_snapshot {
            db.drop_cf(&cf).map_err(db_err)?;
        }
    }
    Ok(())
}

#[derive(Debug, Default, Clone)]
pub struct RecoveryReport {
    /// Index of the snapshot loaded, 0 if none.
    pub snapshot_index: u64,
    pub snapshot_objects: u64,
    pub frames_replayed: u64,
    pub ops_replayed: u64,
    /// Log index the machine is at after recovery.
    pub applied_index: u64,
    pub elapsed: std::time::Duration,
}

/// Build a machine from the database at `log_opts.dir`: current
/// snapshot, then every frame above it. `opts.first_index` is ignored.
/// Returns the machine, its reader, the log opened for appending, and
/// what was recovered. An empty or missing directory is a fresh machine
/// at index 1. A second process on the same directory fails to open
/// (RocksDB's lock).
pub fn recover(
    log_opts: LogOpts,
    mut opts: MachineOpts,
) -> io::Result<(Machine, Reader, Log, RecoveryReport)> {
    let t0 = Instant::now();
    let db = open(&log_opts)?;
    let mut report = RecoveryReport::default();
    let mut bytes_since_snapshot = 0u64;
    let (m, r, next_seq) = {
        let meta = db.cf_handle(CF_META).expect("meta cf");
        let snap_index = match db.get_cf(&meta, META_SNAPSHOT).map_err(db_err)? {
            Some(v) => u64::from_le_bytes(
                v.as_slice()
                    .try_into()
                    .map_err(|_| bad("meta snapshot value"))?,
            ),
            None => 0,
        };
        // Families from snapshots that never became current.
        for other in snapshot_families(&db) {
            if other != snap_index {
                db.drop_cf(&snap_cf(other)).map_err(db_err)?;
            }
        }
        opts.first_index = snap_index + 1;
        let (mut m, r) = Machine::new(opts);
        if snap_index > 0 {
            let cf = db
                .cf_handle(&snap_cf(snap_index))
                .ok_or_else(|| bad(format!("snapshot {snap_index} is current but missing")))?;
            let mut loaded = 0u64;
            for item in db.iterator_cf(&cf, IteratorMode::Start) {
                let (k, v) = item.map_err(db_err)?;
                load_object(&mut m, &k, &v)?;
                loaded += 1;
            }
            m.publish_loaded();
            report.snapshot_index = snap_index;
            report.snapshot_objects = loaded;
        }
        let log = db.cf_handle(CF_LOG).expect("log cf");
        let mut next_seq = 0u64;
        for item in db.iterator_cf(&log, IteratorMode::Start) {
            let (k, v) = item.map_err(db_err)?;
            next_seq = seq_of(&k)? + 1;
            let start = frame_start(&v)?;
            if start <= snap_index {
                continue;
            }
            // Frames since the last snapshot count toward the next one
            // across a restart (`LogStats::bytes` starts here, not at 0).
            bytes_since_snapshot += v.len() as u64;
            let at = m.applied_index();
            if start != at + 1 {
                return Err(bad(format!(
                    "log frame starts at {start}, machine is at {at}: log is not contiguous"
                )));
            }
            let (_, ops) = decode_frame(&v)?;
            m.apply(&ops);
            report.frames_replayed += 1;
            report.ops_replayed += ops.len() as u64;
        }
        (m, r, next_seq)
    };
    let stats = Arc::new(LogStats::default());
    stats
        .bytes
        .store(bytes_since_snapshot, std::sync::atomic::Ordering::Relaxed);
    let mut write_opts = WriteOptions::default();
    write_opts.set_sync(log_opts.fsync);
    let log = Log {
        db,
        next_seq,
        write_opts,
        buf: Vec::with_capacity(1 << 20),
        stats,
    };
    report.applied_index = m.applied_index();
    report.elapsed = t0.elapsed();
    Ok((m, r, log, report))
}

impl From<ApplyError> for io::Error {
    fn from(e: ApplyError) -> Self {
        bad(format!("{e:?}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::{ArenaOpts, KIND_POD};
    use karavel_k8s_proto::k8s::io::api::core::v1 as core;
    use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
    use prost::Message;

    fn pod(name: &str, node: &str) -> Bytes {
        core::Pod {
            metadata: Some(meta::ObjectMeta {
                name: Some(name.into()),
                namespace: Some("default".into()),
                labels: [("app".to_string(), "web".to_string())]
                    .into_iter()
                    .collect(),
                ..Default::default()
            }),
            spec: Some(core::PodSpec {
                node_name: Some(node.into()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
        .into()
    }

    fn key(name: &str) -> Key {
        Key {
            kind: KIND_POD,
            ns: Arc::from("default"),
            name: Arc::from(name),
        }
    }

    fn opts() -> MachineOpts {
        MachineOpts {
            arena: ArenaOpts {
                chunk_size: 1 << 22,
                max_chunks: 8,
                hugepages: false,
                shared: false,
            },
            ring_capacity: 64,
            capacity: 1000,
            first_index: 1,
        }
    }

    fn put(name: &str, node: &str, expected: Option<u64>) -> Op {
        Op::Put {
            key: key(name),
            expected_rv: expected,
            bytes: pod(name, node),
        }
    }

    fn state(r: &Reader) -> Vec<(String, u64, usize)> {
        let mut v = Vec::new();
        r.scan(|ik, b, rv| {
            v.push((
                r.interner.resolve(ik.name).unwrap().to_string(),
                rv,
                b.len(),
            ))
        });
        v.sort();
        v
    }

    #[test]
    fn replay_snapshot_and_stale_families() {
        let dir = std::env::temp_dir().join(format!("karavel-log-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let lo = LogOpts {
            dir: dir.clone(),
            fsync: false,
        };
        let (mut m, r, mut log, rep) = recover(lo.clone(), opts()).unwrap();
        assert_eq!(rep.applied_index, 0);
        let batches: Vec<Vec<Op>> = vec![
            vec![put("a", "n1", Some(0)), put("b", "n1", Some(0))],
            vec![put("a", "n2", Some(99))], // all-conflict batch, no index
            vec![
                put("a", "n2", Some(1)),
                Op::Delete {
                    key: key("b"),
                    expected_rv: None,
                },
            ],
            vec![put("c", "n3", None)],
        ];
        for b in &batches {
            log.append(m.applied_index() + 1, b).unwrap();
            m.apply(b);
        }
        assert_eq!(m.applied_index(), 5);
        let s1 = state(&r);
        drop((m, r, log));

        // Replay from the log alone.
        let (mut m, r, mut log, rep) = recover(lo.clone(), opts()).unwrap();
        assert_eq!(rep.applied_index, 5);
        assert_eq!(rep.frames_replayed, 4);
        assert_eq!(rep.snapshot_index, 0);
        assert_eq!(state(&r), s1);
        assert_eq!(r.index(), 5);
        // Conflicts replay as conflicts.
        assert_eq!(r.rv(&key("a")), Some(3));

        // Snapshot, then more writes, then recover from both.
        for i in 0..20 {
            let b = vec![put(&format!("d{i}"), "n4", None)];
            log.append(m.applied_index() + 1, &b).unwrap();
            m.apply(&b);
        }
        let sr = snapshot(&log.handle(), &r).unwrap();
        assert_eq!(sr.index, 25);
        assert_eq!(sr.objects, 22);
        assert_eq!(sr.frames_removed, 24);
        for i in 0..5 {
            let b = vec![put(&format!("e{i}"), "n5", None)];
            log.append(m.applied_index() + 1, &b).unwrap();
            m.apply(&b);
        }
        let s2 = state(&r);
        assert_eq!(m.applied_index(), 30);
        // A snapshot attempt that crashed before becoming current.
        let h = log.handle();
        h.db.create_cf(snap_cf(30), &db_options()).unwrap();
        drop((m, r, log, h));

        let (m, r, log, rep) = recover(lo.clone(), opts()).unwrap();
        assert_eq!(rep.snapshot_index, 25);
        assert_eq!(rep.snapshot_objects, 22);
        assert_eq!(rep.frames_replayed, 5);
        assert_eq!(rep.applied_index, 30, "{rep:?}");
        assert_eq!(state(&r), s2);
        assert_eq!(m.applied_index(), 30);
        assert_eq!(snapshot_families(&log.handle().db), vec![25]);
        // Watches from the snapshot index work; older ones are gone.
        let mut recs = Vec::new();
        assert!(r.records_after(25, 100, &mut recs).is_ok());
        assert_eq!(recs.len(), 5);
        assert!(r.records_after(10, 100, &mut recs).is_err());
        // A second opener is refused while this one holds the directory.
        assert!(recover(lo.clone(), opts()).is_err());
        drop((m, r, log));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
