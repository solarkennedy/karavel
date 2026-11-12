//! The Raft log in RocksDB: entries by index in one column family, the
//! vote, the purge point and the committed index in another.
//!
//! Durability is RocksDB's write-ahead log, as for the single-node log
//! (`karavel_core::state::log`). An append is written unsynced, which
//! makes it readable at once (replication to followers starts while the
//! local disk is still busy), and handed to a flusher thread that syncs
//! the WAL and only then reports the entries durable. Appends that arrive
//! during a sync share the next one: the group commit. A vote is written
//! synced, in place; RocksDB's WAL is one sequence, so a vote and the
//! appends around it reach the disk in the order they were issued, which
//! is the ordering Raft needs.

use crate::types::{decode, encode, Entry, LogId, TypeConfig, Vote};
use karavel_core::state::log::{db_err, db_options, Db};
use openraft::entry::RaftEntry;
use openraft::storage::{IOFlushed, LogState, RaftLogReader, RaftLogStorage};
use rocksdb::{Direction, IteratorMode, WriteBatch, WriteOptions};
use std::fmt::Debug;
use std::io;
use std::ops::{Bound, RangeBounds};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc};
use std::time::Instant;

pub const CF_LOG: &str = "raft-log";
pub const CF_META: &str = "raft-meta";
const VOTE: &[u8] = b"vote";
const PURGED: &[u8] = b"purged";
const COMMITTED: &[u8] = b"committed";
/// Set once a single-node store's contents have been taken over
/// (`Node::start`): the log index it was at.
pub(crate) const IMPORTED: &[u8] = b"imported";

/// Open (or create) the database a replica keeps everything in: the Raft
/// log, its metadata, and the snapshot families already there.
pub fn open_db(dir: &std::path::Path) -> io::Result<Arc<Db>> {
    std::fs::create_dir_all(dir)?;
    let o = db_options();
    let mut cfs: Vec<String> = Db::list_cf(&o, dir).unwrap_or_default();
    for name in [CF_LOG, CF_META] {
        if !cfs.iter().any(|c| c == name) {
            cfs.push(name.to_string());
        }
    }
    let descs: Vec<rocksdb::ColumnFamilyDescriptor> = cfs
        .iter()
        .map(|c| rocksdb::ColumnFamilyDescriptor::new(c, db_options()))
        .collect();
    Db::open_cf_descriptors(&o, dir, descs)
        .map(Arc::new)
        .map_err(db_err)
}

#[derive(Default)]
pub struct LogStats {
    /// Entries and bytes appended.
    pub entries: AtomicU64,
    pub bytes: AtomicU64,
    /// WAL syncs, and the time in them.
    pub syncs: AtomicU64,
    pub sync_ns_total: AtomicU64,
    pub sync_ns_max: AtomicU64,
}

#[derive(Clone)]
pub struct LogStore {
    db: Arc<Db>,
    /// `None`: no fsync (measurements only), completions are immediate.
    flusher: Option<mpsc::Sender<IOFlushed<TypeConfig>>>,
    pub stats: Arc<LogStats>,
}

impl LogStore {
    /// `db` has the families [`CF_LOG`] and [`CF_META`].
    pub fn new(db: Arc<Db>, fsync: bool) -> LogStore {
        Self::for_replica(db, fsync, 0)
    }

    /// `id`: this replica's, for the faults a checker may ask of its
    /// disk (`faults::disk_delay`).
    pub fn for_replica(db: Arc<Db>, fsync: bool, id: u64) -> LogStore {
        let stats = Arc::new(LogStats::default());
        let flusher = fsync.then(|| {
            let (tx, rx) = mpsc::channel::<IOFlushed<TypeConfig>>();
            let (db, stats) = (db.clone(), stats.clone());
            std::thread::Builder::new()
                .name("raft-wal-sync".into())
                .spawn(move || {
                    while let Ok(first) = rx.recv() {
                        let mut waiting = vec![first];
                        while let Ok(more) = rx.try_recv() {
                            waiting.push(more);
                        }
                        let slow = crate::faults::disk_delay(id);
                        if !slow.is_zero() {
                            std::thread::sleep(slow);
                        }
                        let t = Instant::now();
                        let r = db.flush_wal(true);
                        let ns = t.elapsed().as_nanos() as u64;
                        stats.syncs.fetch_add(1, Relaxed);
                        stats.sync_ns_total.fetch_add(ns, Relaxed);
                        stats.sync_ns_max.fetch_max(ns, Relaxed);
                        if let Err(e) = &r {
                            // As the single-node applier: a failed sync
                            // cannot be retried into a promise.
                            eprintln!("fatal: raft log sync failed: {e}");
                            std::process::abort();
                        }
                        for cb in waiting {
                            cb.io_completed(Ok(()));
                        }
                    }
                })
                .expect("wal sync thread");
            tx
        });
        LogStore { db, flusher, stats }
    }

    fn log(&self) -> Arc<rocksdb::BoundColumnFamily<'_>> {
        self.db.cf_handle(CF_LOG).expect("raft log family")
    }

    fn meta(&self) -> Arc<rocksdb::BoundColumnFamily<'_>> {
        self.db.cf_handle(CF_META).expect("raft meta family")
    }

    fn get_meta<T: for<'a> serde::Deserialize<'a>>(&self, key: &[u8]) -> io::Result<Option<T>> {
        match self.db.get_cf(&self.meta(), key).map_err(db_err)? {
            Some(v) => decode(&v).map(Some),
            None => Ok(None),
        }
    }

    fn synced() -> WriteOptions {
        let mut o = WriteOptions::default();
        o.set_sync(true);
        o
    }

    /// Bytes appended so far (for a size-based snapshot trigger).
    pub fn appended_bytes(&self) -> u64 {
        self.stats.bytes.load(Relaxed)
    }
}

impl RaftLogReader<TypeConfig> for LogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + Send>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry>, io::Error> {
        let start = match range.start_bound() {
            Bound::Included(&i) => i,
            Bound::Excluded(&i) => i + 1,
            Bound::Unbounded => 0,
        };
        let mut out = Vec::new();
        let from = start.to_be_bytes();
        for item in self
            .db
            .iterator_cf(&self.log(), IteratorMode::From(&from, Direction::Forward))
        {
            let (k, v) = item.map_err(db_err)?;
            let index = u64::from_be_bytes(k.as_ref().try_into().map_err(|_| bad("log key"))?);
            if !range.contains(&index) {
                break;
            }
            out.push(decode::<Entry>(&v)?);
        }
        Ok(out)
    }

    async fn read_vote(&mut self) -> Result<Option<Vote>, io::Error> {
        self.get_meta(VOTE)
    }
}

fn bad(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

impl RaftLogStorage<TypeConfig> for LogStore {
    type LogReader = LogStore;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let last = match self.db.iterator_cf(&self.log(), IteratorMode::End).next() {
            Some(item) => Some(decode::<Entry>(&item.map_err(db_err)?.1)?.log_id()),
            None => None,
        };
        let purged: Option<LogId> = self.get_meta(PURGED)?;
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id: last.or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote) -> Result<(), io::Error> {
        self.db
            .put_cf_opt(&self.meta(), VOTE, encode(vote)?, &Self::synced())
            .map_err(db_err)
    }

    /// Unsynced: a lost value is an older one, which only means a restart
    /// re-applies from a little further back.
    async fn save_committed(&mut self, committed: Option<LogId>) -> Result<(), io::Error> {
        match committed {
            Some(c) => self
                .db
                .put_cf(&self.meta(), COMMITTED, encode(&c)?)
                .map_err(db_err),
            None => Ok(()),
        }
    }

    async fn read_committed(&mut self) -> Result<Option<LogId>, io::Error> {
        self.get_meta(COMMITTED)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = Entry> + Send,
        I::IntoIter: Send,
    {
        let log = self.log();
        let mut batch = WriteBatch::default();
        let (mut n, mut bytes) = (0u64, 0u64);
        for e in entries {
            let v = encode(&e)?;
            n += 1;
            bytes += v.len() as u64;
            batch.put_cf(&log, e.index().to_be_bytes(), v);
        }
        self.db
            .write_opt(batch, &WriteOptions::default())
            .map_err(db_err)?;
        self.stats.entries.fetch_add(n, Relaxed);
        self.stats.bytes.fetch_add(bytes, Relaxed);
        match &self.flusher {
            Some(tx) => {
                if let Err(e) = tx.send(callback) {
                    e.0.io_completed(Err(io::Error::other("wal sync thread is gone")));
                }
            }
            None => callback.io_completed(Ok(())),
        }
        Ok(())
    }

    async fn truncate_after(&mut self, last_log_id: Option<LogId>) -> Result<(), io::Error> {
        let start = match last_log_id {
            Some(id) => id.index() + 1,
            None => 0,
        };
        let log = self.log();
        let mut batch = WriteBatch::default();
        batch.delete_range_cf(&log, start.to_be_bytes(), u64::MAX.to_be_bytes());
        batch.delete_cf(&log, u64::MAX.to_be_bytes());
        self.db.write_opt(batch, &Self::synced()).map_err(db_err)
    }

    async fn purge(&mut self, log_id: LogId) -> Result<(), io::Error> {
        let log = self.log();
        let mut batch = WriteBatch::default();
        batch.put_cf(&self.meta(), PURGED, encode(&log_id)?);
        batch.delete_range_cf(&log, 0u64.to_be_bytes(), (log_id.index() + 1).to_be_bytes());
        self.db
            .write_opt(batch, &WriteOptions::default())
            .map_err(db_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sm::StateMachine;
    use karavel_core::state::{ArenaOpts, Machine, MachineOpts};
    use openraft::testing::log::{StoreBuilder, Suite};
    use openraft::type_config::TypeConfigExt;
    use openraft::StorageError;
    use std::sync::atomic::AtomicUsize;

    struct Builder(AtomicUsize);

    /// Removes the database directory when a suite case is done with it.
    struct Dir(std::path::PathBuf);
    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    impl StoreBuilder<TypeConfig, LogStore, StateMachine, Dir> for Builder {
        async fn build(&self) -> Result<(Dir, LogStore, StateMachine), StorageError<TypeConfig>> {
            let dir = std::env::temp_dir().join(format!(
                "karavel-repl-suite-{}-{}",
                std::process::id(),
                self.0.fetch_add(1, Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let db = open_db(&dir).expect("open");
            let (m, r) = Machine::new(MachineOpts {
                arena: ArenaOpts {
                    chunk_size: 1 << 22,
                    max_chunks: 8,
                    hugepages: false,
                    shared: false,
                },
                ring_capacity: 1 << 10,
                capacity: 4096,
                first_index: 1,
            });
            let (sm, _) = StateMachine::new(m, r, db.clone(), dir.clone());
            Ok((Dir(dir), LogStore::new(db, true), sm))
        }
    }

    /// openraft's own conformance suite for a log store and state machine.
    #[test]
    fn storage_suite() {
        TypeConfig::run(async {
            Suite::test_all(Builder(AtomicUsize::new(0))).await.unwrap();
        });
    }
}
