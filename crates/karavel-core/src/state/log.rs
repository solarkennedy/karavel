//! The durable log and snapshots (ARCHITECTURE.md §4 "Durability",
//! "Snapshots are log compaction").
//!
//! The log is a sequence of *proposed batches*: exactly what `apply` sees,
//! conflicts included, so a replay produces the same results and the same
//! state (§4 "pure function of the log"). Each batch is one frame in an
//! append-only segment file, written and fsynced before it is applied, so
//! a write is visible and acknowledged only once it is durable. One
//! fsync per batch is the group commit.
//!
//! A snapshot is the live object set at a published index, written by a
//! reader under an epoch pin while the applier keeps going. Segments
//! wholly below the newest snapshot are deleted. Recovery loads the
//! newest snapshot, replays every frame above its index, and checks that
//! each frame's recorded start index is where the machine is: a restart
//! is a determinism check of the log against itself.
//!
//! Not RocksDB (as §4 once said): the log is only ever read back
//! sequentially and the object set only ever as a whole, so a keyed store
//! would add write amplification and a C++ build for nothing. See §13.

use super::index::Key;
use super::machine::{ApplyError, Machine, MachineOpts, Op, Reader};
use bytes::Bytes;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Instant;

const SEG_MAGIC: &[u8; 8] = b"KRVLOG01";
const SNAP_MAGIC: &[u8; 8] = b"KRVSNP01";
const OP_PUT: u8 = 1;
const OP_DELETE: u8 = 2;

#[derive(Clone, Debug)]
pub struct LogOpts {
    pub dir: PathBuf,
    /// A new segment is started once the current one exceeds this.
    pub segment_bytes: u64,
    /// fsync every frame. Off only for experiments that want to measure
    /// what durability costs; never for a benchmark run.
    pub fsync: bool,
}

impl LogOpts {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        LogOpts {
            dir: dir.into(),
            segment_bytes: 256 << 20,
            fsync: true,
        }
    }
}

#[derive(Default)]
pub struct LogStats {
    pub frames: AtomicU64,
    pub bytes: AtomicU64,
    pub fsync_ns_total: AtomicU64,
    pub fsync_ns_max: AtomicU64,
    pub segments_started: AtomicU64,
}

/// The append side. Owned by the applier thread.
pub struct Log {
    opts: LogOpts,
    seg: Option<Segment>,
    buf: Vec<u8>,
    pub stats: Arc<LogStats>,
}

struct Segment {
    file: File,
    len: u64,
}

fn seg_path(dir: &Path, first: u64) -> PathBuf {
    dir.join(format!("{first:020}.log"))
}

fn snap_path(dir: &Path, index: u64) -> PathBuf {
    dir.join(format!("{index:020}.snap"))
}

fn fsync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}

fn parse_name(name: &str, ext: &str) -> Option<u64> {
    name.strip_suffix(ext)?.parse().ok()
}

fn list(dir: &Path, ext: &str) -> io::Result<Vec<u64>> {
    let mut v: Vec<u64> = fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .filter_map(|e| parse_name(&e.file_name().to_string_lossy(), ext))
        .collect();
    v.sort_unstable();
    Ok(v)
}

impl Log {
    /// Open for appending at `next`: a fresh segment starting at that
    /// index, so nothing is ever appended after a truncated tail.
    pub fn open(opts: LogOpts, next: u64) -> io::Result<Log> {
        fs::create_dir_all(&opts.dir)?;
        let mut l = Log {
            opts,
            seg: None,
            buf: Vec::with_capacity(1 << 20),
            stats: Arc::new(LogStats::default()),
        };
        l.roll(next)?;
        Ok(l)
    }

    fn roll(&mut self, first: u64) -> io::Result<()> {
        let path = seg_path(&self.opts.dir, first);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        file.write_all(SEG_MAGIC)?;
        file.write_all(&first.to_le_bytes())?;
        if self.opts.fsync {
            file.sync_all()?;
            fsync_dir(&self.opts.dir)?;
        }
        self.seg = Some(Segment { file, len: 16 });
        self.stats.segments_started.fetch_add(1, Relaxed);
        Ok(())
    }

    /// Write one batch, which `apply` will see starting at log index
    /// `start`, and make it durable. Returns once it is.
    pub fn append(&mut self, start: u64, ops: &[Op]) -> io::Result<()> {
        self.buf.clear();
        self.buf.extend_from_slice(&[0u8; 8]); // len + crc, filled below
        self.buf.extend_from_slice(&start.to_le_bytes());
        self.buf
            .extend_from_slice(&(ops.len() as u32).to_le_bytes());
        for op in ops {
            encode_op(&mut self.buf, op);
        }
        let payload_len = (self.buf.len() - 8) as u32;
        let crc = crc32fast::hash(&self.buf[8..]);
        self.buf[0..4].copy_from_slice(&payload_len.to_le_bytes());
        self.buf[4..8].copy_from_slice(&crc.to_le_bytes());
        if self.seg.as_ref().map(|s| s.len).unwrap_or(0) >= self.opts.segment_bytes {
            self.roll(start)?;
        }
        let seg = self.seg.as_mut().expect("open segment");
        seg.file.write_all(&self.buf)?;
        seg.len += self.buf.len() as u64;
        if self.opts.fsync {
            let t = Instant::now();
            seg.file.sync_data()?;
            let ns = t.elapsed().as_nanos() as u64;
            self.stats.fsync_ns_total.fetch_add(ns, Relaxed);
            self.stats.fsync_ns_max.fetch_max(ns, Relaxed);
        }
        self.stats.frames.fetch_add(1, Relaxed);
        self.stats.bytes.fetch_add(self.buf.len() as u64, Relaxed);
        Ok(())
    }

    pub fn dir(&self) -> &Path {
        &self.opts.dir
    }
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

fn bad(msg: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

fn decode_frame(payload: &[u8]) -> io::Result<(u64, Vec<Op>)> {
    let mut c = Cursor(payload);
    let start = c.u64()?;
    let n = c.u32()? as usize;
    let mut ops = Vec::with_capacity(n);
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
    if !c.0.is_empty() {
        return Err(bad("frame has trailing bytes"));
    }
    Ok((start, ops))
}

/// Read every frame of a segment in order. A torn tail (short or
/// checksum-failing final frame) is truncated away and reading stops
/// there; a bad frame followed by more data is corruption and an error.
fn read_segment(path: &Path, mut f: impl FnMut(u64, Vec<Op>) -> io::Result<()>) -> io::Result<u64> {
    let total = fs::metadata(path)?.len();
    let mut r = BufReader::with_capacity(1 << 20, File::open(path)?);
    let mut hdr = [0u8; 16];
    r.read_exact(&mut hdr)?;
    if &hdr[..8] != SEG_MAGIC {
        return Err(bad("segment magic"));
    }
    let first = u64::from_le_bytes(hdr[8..].try_into().unwrap());
    let mut pos = 16u64;
    let mut payload = Vec::new();
    // Where a torn tail starts, if one was found.
    let mut torn_at = None;
    loop {
        let mut fh = [0u8; 8];
        let got = read_up_to(&mut r, &mut fh)?;
        if got == 0 {
            break;
        }
        if got < 8 {
            torn_at = Some(pos);
            break;
        }
        let len = u32::from_le_bytes(fh[..4].try_into().unwrap()) as usize;
        let crc = u32::from_le_bytes(fh[4..].try_into().unwrap());
        if len == 0 {
            torn_at = Some(pos);
            break;
        }
        payload.resize(len, 0);
        let got = read_up_to(&mut r, &mut payload)?;
        if got < len || crc32fast::hash(&payload) != crc {
            if pos + 8 + got as u64 >= total {
                // Only a tail can be torn.
                torn_at = Some(pos);
                break;
            }
            return Err(bad("frame checksum"));
        }
        let (start, ops) = decode_frame(&payload)?;
        f(start, ops)?;
        pos += 8 + len as u64;
    }
    drop(r);
    if let Some(at) = torn_at {
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(at)?;
        file.sync_all()?;
    }
    Ok(first)
}

fn read_up_to(r: &mut impl Read, buf: &mut [u8]) -> io::Result<usize> {
    let mut n = 0;
    while n < buf.len() {
        match r.read(&mut buf[n..]) {
            Ok(0) => break,
            Ok(k) => n += k,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(n)
}

/// Write the live object set at the reader's current published index to
/// `dir`, then delete log segments and older snapshots it makes
/// redundant. Returns the snapshot's index. Holds an epoch pin for the
/// scan: the applier keeps going, slots retired meanwhile are reclaimed
/// once this returns.
pub fn snapshot(dir: &Path, reader: &Reader) -> io::Result<SnapshotReport> {
    let t0 = Instant::now();
    let tmp = dir.join("snapshot.tmp");
    let index;
    let mut count = 0u64;
    let mut bytes = 0u64;
    {
        let file = File::create(&tmp)?;
        let mut w = BufWriter::with_capacity(4 << 20, file);
        w.write_all(SNAP_MAGIC)?;
        w.write_all(&[0u8; 16])?; // index + count, patched below
        let mut rec = Vec::with_capacity(1 << 14);
        let mut err = None;
        let g = reader.pin();
        let snap = reader.snapshot();
        index = snap.index;
        reader.scan_at(snap, |ik, b, rv| {
            if err.is_some() {
                return;
            }
            let ns = reader.interner.resolve(ik.ns).unwrap_or_default();
            let name = reader.interner.resolve(ik.name).unwrap_or_default();
            rec.clear();
            rec.push(ik.kind);
            rec.extend_from_slice(&rv.to_le_bytes());
            rec.extend_from_slice(&(ns.len() as u16).to_le_bytes());
            rec.extend_from_slice(&(name.len() as u16).to_le_bytes());
            rec.extend_from_slice(&(b.len() as u32).to_le_bytes());
            rec.extend_from_slice(ns.as_bytes());
            rec.extend_from_slice(name.as_bytes());
            rec.extend_from_slice(b);
            let crc = crc32fast::hash(&rec);
            if let Err(e) = w
                .write_all(&rec)
                .and_then(|_| w.write_all(&crc.to_le_bytes()))
            {
                err = Some(e);
            }
            count += 1;
            bytes += b.len() as u64;
        });
        drop(g);
        if let Some(e) = err {
            return Err(e);
        }
        w.write_all(SNAP_MAGIC)?; // trailer: the file is complete
        let mut file = w.into_inner().map_err(|e| e.into_error())?;
        file.seek(SeekFrom::Start(8))?;
        file.write_all(&index.to_le_bytes())?;
        file.write_all(&count.to_le_bytes())?;
        file.sync_all()?;
    }
    let path = snap_path(dir, index);
    fs::rename(&tmp, &path)?;
    fsync_dir(dir)?;
    // Older snapshots and segments wholly covered by this one.
    let mut removed = 0;
    for s in list(dir, ".snap")? {
        if s < index {
            fs::remove_file(snap_path(dir, s))?;
        }
    }
    let segs = list(dir, ".log")?;
    for (i, &first) in segs.iter().enumerate() {
        // Segment i holds [first, segs[i+1]); the last one is always kept.
        if let Some(&next) = segs.get(i + 1) {
            if next <= index + 1 {
                fs::remove_file(seg_path(dir, first))?;
                removed += 1;
            }
        }
    }
    fsync_dir(dir)?;
    Ok(SnapshotReport {
        index,
        objects: count,
        object_bytes: bytes,
        segments_removed: removed,
        elapsed: t0.elapsed(),
    })
}

#[derive(Debug, Clone)]
pub struct SnapshotReport {
    pub index: u64,
    pub objects: u64,
    pub object_bytes: u64,
    pub segments_removed: usize,
    pub elapsed: std::time::Duration,
}

/// Read a snapshot file, calling `f` per object. Returns its index.
fn read_snapshot(
    path: &Path,
    mut f: impl FnMut(Key, u64, &[u8]) -> io::Result<()>,
) -> io::Result<(u64, u64)> {
    let file = File::open(path)?;
    let mut r = BufReader::with_capacity(4 << 20, file);
    let mut hdr = [0u8; 24];
    r.read_exact(&mut hdr)?;
    if &hdr[..8] != SNAP_MAGIC {
        return Err(bad("snapshot magic"));
    }
    let index = u64::from_le_bytes(hdr[8..16].try_into().unwrap());
    let count = u64::from_le_bytes(hdr[16..24].try_into().unwrap());
    let mut rec = Vec::with_capacity(1 << 14);
    for _ in 0..count {
        let mut fixed = [0u8; 17];
        r.read_exact(&mut fixed)?;
        let kind = fixed[0];
        let rv = u64::from_le_bytes(fixed[1..9].try_into().unwrap());
        let ns_len = u16::from_le_bytes(fixed[9..11].try_into().unwrap()) as usize;
        let name_len = u16::from_le_bytes(fixed[11..13].try_into().unwrap()) as usize;
        let len = u32::from_le_bytes(fixed[13..17].try_into().unwrap()) as usize;
        rec.clear();
        rec.extend_from_slice(&fixed);
        rec.resize(17 + ns_len + name_len + len, 0);
        r.read_exact(&mut rec[17..])?;
        let mut crc = [0u8; 4];
        r.read_exact(&mut crc)?;
        if crc32fast::hash(&rec) != u32::from_le_bytes(crc) {
            return Err(bad("snapshot record checksum"));
        }
        let ns = std::str::from_utf8(&rec[17..17 + ns_len]).map_err(|_| bad("utf8"))?;
        let name = std::str::from_utf8(&rec[17 + ns_len..17 + ns_len + name_len])
            .map_err(|_| bad("utf8"))?;
        let key = Key {
            kind,
            ns: Arc::from(ns),
            name: Arc::from(name),
        };
        f(key, rv, &rec[17 + ns_len + name_len..])?;
    }
    let mut trailer = [0u8; 8];
    r.read_exact(&mut trailer)?;
    if &trailer != SNAP_MAGIC {
        return Err(bad("snapshot trailer"));
    }
    Ok((index, count))
}

#[derive(Debug, Default, Clone)]
pub struct RecoveryReport {
    /// Index of the snapshot loaded, 0 if none.
    pub snapshot_index: u64,
    pub snapshot_objects: u64,
    pub frames_replayed: u64,
    pub ops_replayed: u64,
    pub segments: usize,
    /// Log index the machine is at after recovery.
    pub applied_index: u64,
    pub elapsed: std::time::Duration,
}

/// Build a machine from `dir`: newest snapshot, then every frame above
/// it. `opts.first_index` is ignored. Returns the machine, its reader,
/// the log opened for appending, and what was recovered. An empty or
/// missing directory is a fresh machine at index 1.
pub fn recover(
    log_opts: LogOpts,
    mut opts: MachineOpts,
) -> io::Result<(Machine, Reader, Log, RecoveryReport)> {
    let t0 = Instant::now();
    let dir = log_opts.dir.clone();
    fs::create_dir_all(&dir)?;
    let mut report = RecoveryReport::default();
    let snaps = list(&dir, ".snap")?;
    let snap_index = snaps.last().copied().unwrap_or(0);
    opts.first_index = snap_index + 1;
    let (mut m, r) = Machine::new(opts);
    if snap_index > 0 {
        let mut loaded = 0u64;
        let (idx, _) = read_snapshot(&snap_path(&dir, snap_index), |key, rv, bytes| {
            m.load(&key, rv, bytes).map_err(|e| {
                io::Error::new(io::ErrorKind::InvalidData, format!("snapshot load: {e:?}"))
            })?;
            loaded += 1;
            Ok(())
        })?;
        if idx != snap_index {
            return Err(bad("snapshot index does not match its name"));
        }
        m.publish_loaded();
        report.snapshot_index = snap_index;
        report.snapshot_objects = loaded;
    }
    // Segments at or below the snapshot may still exist (crash between
    // the snapshot rename and the segment deletion); frames below the
    // snapshot are skipped by index.
    let segs = list(&dir, ".log")?;
    report.segments = segs.len();
    for &first in &segs {
        read_segment(&seg_path(&dir, first), |start, ops| {
            let at = m.applied_index();
            if start <= snap_index {
                return Ok(());
            }
            if start != at + 1 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "log frame starts at {start}, machine is at {at}: log is not contiguous"
                    ),
                ));
            }
            m.apply(&ops);
            report.frames_replayed += 1;
            report.ops_replayed += ops.len() as u64;
            Ok(())
        })?;
    }
    let next = m.applied_index() + 1;
    let log = Log::open(log_opts, next)?;
    report.applied_index = m.applied_index();
    report.elapsed = t0.elapsed();
    Ok((m, r, log, report))
}

impl From<ApplyError> for io::Error {
    fn from(e: ApplyError) -> Self {
        io::Error::new(io::ErrorKind::InvalidData, format!("{e:?}"))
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
    fn replay_snapshot_and_torn_tail() {
        let dir = std::env::temp_dir().join(format!("karavel-log-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let lo = LogOpts {
            dir: dir.clone(),
            segment_bytes: 2000,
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
        let mut expected = Vec::new();
        for b in &batches {
            log.append(m.applied_index() + 1, b).unwrap();
            expected.push(m.apply(b));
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

        // Snapshot, more writes across a segment roll, then a torn tail.
        for i in 0..20 {
            let b = vec![put(&format!("d{i}"), "n4", None)];
            log.append(m.applied_index() + 1, &b).unwrap();
            m.apply(&b);
        }
        let sr = snapshot(&dir, &r).unwrap();
        assert_eq!(sr.index, 25);
        assert_eq!(sr.objects, 22);
        assert!(sr.segments_removed >= 1, "{sr:?}");
        for i in 0..5 {
            let b = vec![put(&format!("e{i}"), "n5", None)];
            log.append(m.applied_index() + 1, &b).unwrap();
            m.apply(&b);
        }
        let s2 = state(&r);
        assert_eq!(m.applied_index(), 30);
        drop((m, r, log));
        // Tear the last segment: chop the final frame in half.
        let segs = list(&dir, ".log").unwrap();
        let last = seg_path(&dir, *segs.last().unwrap());
        let len = fs::metadata(&last).unwrap().len();
        let f = OpenOptions::new().write(true).open(&last).unwrap();
        f.set_len(len - 40).unwrap();

        let (m, r, _log, rep) = recover(lo.clone(), opts()).unwrap();
        assert_eq!(rep.snapshot_index, 25);
        assert_eq!(rep.snapshot_objects, 22);
        assert_eq!(rep.applied_index, 29, "{rep:?}");
        let mut s2_minus = s2.clone();
        s2_minus.retain(|(n, _, _)| n != "e4");
        assert_eq!(state(&r), s2_minus);
        assert_eq!(m.applied_index(), 29);
        // Watches from the snapshot index work; older ones are gone.
        let mut recs = Vec::new();
        assert!(r.records_after(25, 100, &mut recs).is_ok());
        assert_eq!(recs.len(), 4);
        assert!(r.records_after(10, 100, &mut recs).is_err());
        let _ = fs::remove_dir_all(&dir);
    }
}
