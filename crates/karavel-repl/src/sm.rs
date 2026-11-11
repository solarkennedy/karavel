//! The state machine under Raft: `karavel_core`'s `Machine`, applying
//! committed batches, and its snapshots.
//!
//! The machine is in memory and the snapshot is what persists (openraft's
//! "transient state machine, persistent snapshots"): after a restart the
//! machine is empty, openraft installs the current snapshot and re-applies
//! the log from there to the saved committed index. That is the same
//! procedure a follower too far behind goes through with a snapshot sent
//! by the leader, so there is one way state is rebuilt and it runs on
//! every start.
//!
//! A snapshot is the live object set as of a log id, in a column family
//! of its own (`snap-<n>`), written by a thread that pins the epoch and
//! takes the published index snapshot while the applier is known to be
//! between batches, then walks it while applying continues. Installing
//! one resets the machine in place (`Machine::reset_to`): readers keep
//! their mappings, watch cursors get `Gone` and list again.

use crate::logstore::CF_META;
use crate::types::{
    decode, encode, Applied, Check, Cmd, LogId, Snapshot, SnapshotMeta, StoredMembership,
    TypeConfig,
};
use futures_util::{Stream, TryStreamExt};
use karavel_core::state::log::{db_err, db_options, load_object, write_object_set, Db};
use karavel_core::state::{Machine, Reader};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::EntryPayload;
use rocksdb::{IteratorMode, WriteOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Instant;
use tokio::sync::{oneshot, watch};

pub const SNAP_PREFIX: &str = "snap-";
/// The file a replica leaves in its directory when its state differed
/// from the leader's, and will not start beside.
pub const DIVERGED: &str = "DIVERGED";

/// Why a replica stopped itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Divergence {
    /// This replica's state was not the leader's at the same log
    /// position: checksums recorded at the `Check` entry at log index
    /// `at`, compared at the one at `found_at`. Each is (resourceVersion,
    /// checksum).
    FromLeader {
        at: u64,
        found_at: u64,
        leader: (u64, u128),
        mine: (u64, u128),
    },
    /// The objects this replica holds do not add up to the checksum it
    /// kept while applying: found re-reading every object for a
    /// snapshot at resourceVersion `index`.
    FromItself { index: u64, kept: u128, found: u128 },
}

impl std::fmt::Display for Divergence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Divergence::FromLeader {
                at,
                found_at,
                leader,
                mine,
            } => write!(
                f,
                "state differs from the leader's at log index {at} (compared at {found_at}): \
                 leader resourceVersion {} checksum {:032x}, this replica resourceVersion {} checksum {:032x}",
                leader.0, leader.1, mine.0, mine.1
            ),
            Divergence::FromItself { index, kept, found } => write!(
                f,
                "stored objects do not match the checksum kept while applying, at resourceVersion {index}: \
                 kept {kept:032x}, objects sum to {found:032x}"
            ),
        }
    }
}

/// The marker's contents, if `dir` holds one.
pub fn diverged_marker(dir: &Path) -> Option<String> {
    std::fs::read_to_string(dir.join(DIVERGED)).ok()
}
const CURRENT: &[u8] = b"snapshot";

/// A snapshot's data: the column family holding the object set, and the
/// operation index (resourceVersion) it is as of.
#[derive(Clone)]
pub struct SnapData {
    pub db: Arc<Db>,
    pub cf: String,
    pub index: u64,
}

/// What `raft-meta/snapshot` holds: which family is current and its meta.
#[derive(serde::Serialize, serde::Deserialize)]
struct Current {
    cf: String,
    index: u64,
    meta: SnapshotMeta,
}

#[derive(Default)]
pub struct SmStats {
    pub batches: AtomicU64,
    pub snapshots_built: AtomicU64,
    pub snapshots_installed: AtomicU64,
    pub snapshot_ms_last: AtomicU64,
    pub snapshot_objects_last: AtomicU64,
    /// `Check` entries applied, and those that had something to compare.
    pub checks: AtomicU64,
    pub checks_compared: AtomicU64,
    /// Snapshots whose object set was re-read and summed against the
    /// running checksum as they were built.
    pub scrubs: AtomicU64,
}

struct Applied_ {
    last: Option<LogId>,
    membership: StoredMembership,
    /// What this replica recorded at the last `Check` entry it applied:
    /// the entry's log index, the machine's index and checksum then.
    check: Option<Check>,
}

type Built = io::Result<(String, u64, u64)>;

struct SnapJob {
    /// Signalled once the epoch is pinned and the index snapshot taken.
    pinned: mpsc::Sender<()>,
    /// The machine's checksum at that snapshot.
    digest: u128,
    done: oneshot::Sender<Built>,
}

struct Inner {
    machine: Mutex<Machine>,
    state: Mutex<Applied_>,
    db: Arc<Db>,
    /// The machine's applied operation index, for whoever waits to read
    /// its own write.
    applied: watch::Sender<u64>,
    /// One past the index of the last log entry applied (0: none), for
    /// linearizable reads: a reader waits here for a read index.
    applied_log: watch::Sender<u64>,
    snap_jobs: Mutex<mpsc::Sender<SnapJob>>,
    seq: AtomicU64,
    stats: Arc<SmStats>,
    dir: PathBuf,
    diverged: watch::Sender<Option<Divergence>>,
}

#[derive(Clone)]
pub struct StateMachine {
    inner: Arc<Inner>,
}

/// Stop for good: leave the marker and tell whoever watches. The error
/// returned fails the apply (or the snapshot), which stops this
/// replica's Raft.
fn fail(dir: &Path, diverged: &watch::Sender<Option<Divergence>>, d: Divergence) -> io::Error {
    let text = format!(
        "{d}\n\nThis replica stopped itself and will not start while this file exists.\n\
         See docs/phase2/replication (\"A replica that differs\").\n"
    );
    let _ = std::fs::write(dir.join(DIVERGED), text);
    diverged.send_replace(Some(d.clone()));
    io::Error::other(d.to_string())
}

fn snapshot_families(db: &Db) -> Vec<String> {
    Db::list_cf(&db_options(), db.path())
        .unwrap_or_default()
        .into_iter()
        .filter(|c| c.starts_with(SNAP_PREFIX))
        .collect()
}

/// A family name no earlier snapshot in this database has used.
pub(crate) fn fresh_family(db: &Db, seq: &AtomicU64, index: u64) -> String {
    loop {
        let name = format!("{SNAP_PREFIX}{index:020}-{}", seq.fetch_add(1, Relaxed));
        if db.cf_handle(&name).is_none() {
            return name;
        }
    }
}

impl StateMachine {
    /// `machine` is fresh; `db` has the family [`CF_META`].
    pub fn new(
        machine: Machine,
        reader: Reader,
        db: Arc<Db>,
        dir: PathBuf,
    ) -> (StateMachine, watch::Receiver<u64>) {
        let (applied, applied_rx) = watch::channel(machine.applied_index());
        let diverged = watch::channel(None).0;
        let (dir2, diverged2) = (dir.clone(), diverged.clone());
        let (tx, rx) = mpsc::channel::<SnapJob>();
        let stats = Arc::new(SmStats::default());
        let seq = AtomicU64::new(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0),
        );
        let (db2, stats2) = (db.clone(), stats.clone());
        let seq2 = AtomicU64::new(seq.load(Relaxed) + (1 << 32));
        std::thread::Builder::new()
            .name("raft-snapshot".into())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    let t = Instant::now();
                    let g = reader.pin();
                    let snap = reader.snapshot();
                    let _ = job.pinned.send(());
                    let name = fresh_family(&db2, &seq2, snap.index);
                    let r = db2
                        .create_cf(&name, &db_options())
                        .map_err(db_err)
                        .and_then(|_| write_object_set(&db2, &name, &reader, snap))
                        .and_then(|(objects, _, found)| {
                            // Every object was just read back: they must
                            // add up to what applying them added up to.
                            stats2.scrubs.fetch_add(1, Relaxed);
                            if found == job.digest {
                                return Ok((name, snap.index, objects));
                            }
                            let d = Divergence::FromItself {
                                index: snap.index,
                                kept: job.digest,
                                found,
                            };
                            Err(fail(&dir2, &diverged2, d))
                        });
                    drop(g);
                    if let Ok((_, _, objects)) = &r {
                        stats2.snapshot_objects_last.store(*objects, Relaxed);
                        stats2
                            .snapshot_ms_last
                            .store(t.elapsed().as_millis() as u64, Relaxed);
                    }
                    let _ = job.done.send(r);
                }
            })
            .expect("snapshot thread");
        (
            StateMachine {
                inner: Arc::new(Inner {
                    machine: Mutex::new(machine),
                    state: Mutex::new(Applied_ {
                        last: None,
                        membership: StoredMembership::default(),
                        check: None,
                    }),
                    dir,
                    diverged,
                    db,
                    applied,
                    applied_log: watch::channel(0).0,
                    snap_jobs: Mutex::new(tx),
                    seq,
                    stats,
                }),
            },
            applied_rx,
        )
    }

    /// One past the index of the last log entry this machine has applied.
    pub fn applied_log(&self) -> watch::Receiver<u64> {
        self.inner.applied_log.subscribe()
    }

    /// Set once, when a `Check` found this replica's state different.
    pub fn diverged(&self) -> watch::Receiver<Option<Divergence>> {
        self.inner.diverged.subscribe()
    }

    /// What this replica recorded at the last `Check` entry it applied,
    /// and the machine's index now.
    pub fn last_check(&self) -> (Option<Check>, u64) {
        let c = self.inner.state.lock().unwrap().check;
        (c, *self.inner.applied.borrow())
    }

    /// Run `f` on the machine, outside the log. For tests that need a
    /// replica to be wrong.
    #[doc(hidden)]
    pub fn with_machine<R>(&self, f: impl FnOnce(&mut Machine) -> R) -> R {
        f(&mut self.inner.machine.lock().unwrap())
    }

    /// Apply a `Check` entry at log index `log_index`: compare, record.
    fn check(&self, log_index: u64, theirs: &Check) -> io::Result<()> {
        let (index, digest) = {
            let m = self.inner.machine.lock().unwrap();
            (m.applied_index(), m.digest())
        };
        let stats = &self.inner.stats;
        stats.checks.fetch_add(1, Relaxed);
        let mut s = self.inner.state.lock().unwrap();
        let mine = s.check.replace(Check {
            at: log_index,
            index,
            digest,
        });
        let Some(mine) = mine.filter(|m| theirs.at != 0 && m.at == theirs.at) else {
            return Ok(());
        };
        stats.checks_compared.fetch_add(1, Relaxed);
        if (mine.index, mine.digest) == (theirs.index, theirs.digest) {
            return Ok(());
        }
        let d = Divergence::FromLeader {
            at: theirs.at,
            found_at: log_index,
            leader: (theirs.index, theirs.digest),
            mine: (mine.index, mine.digest),
        };
        drop(s);
        Err(fail(&self.inner.dir, &self.inner.diverged, d))
    }

    pub fn stats(&self) -> Arc<SmStats> {
        self.inner.stats.clone()
    }

    pub(crate) fn db(&self) -> &Arc<Db> {
        &self.inner.db
    }

    pub(crate) fn fresh_family(&self, index: u64) -> String {
        fresh_family(&self.inner.db, &self.inner.seq, index)
    }

    fn current(&self) -> io::Result<Option<Current>> {
        let meta = self.inner.db.cf_handle(CF_META).expect("raft meta family");
        match self.inner.db.get_cf(&meta, CURRENT).map_err(db_err)? {
            Some(v) => decode(&v).map(Some),
            None => Ok(None),
        }
    }

    /// Make `cur` the current snapshot (one synced write, which also
    /// covers the unsynced object set before it), then drop the others.
    fn make_current(&self, cur: &Current) -> io::Result<()> {
        let db = &self.inner.db;
        let meta = db.cf_handle(CF_META).expect("raft meta family");
        let mut synced = WriteOptions::default();
        synced.set_sync(true);
        db.put_cf_opt(&meta, CURRENT, encode(cur)?, &synced)
            .map_err(db_err)?;
        for other in snapshot_families(db) {
            if other != cur.cf {
                let _ = db.drop_cf(&other);
            }
        }
        Ok(())
    }
}

pub struct Builder {
    sm: StateMachine,
    meta: SnapshotMeta,
    done: Option<oneshot::Receiver<Built>>,
}

impl RaftSnapshotBuilder<TypeConfig> for Builder {
    type SnapshotData = SnapData;

    async fn build_snapshot(&mut self) -> Result<Snapshot<SnapData>, io::Error> {
        let done = self
            .done
            .take()
            .ok_or_else(|| io::Error::other("snapshot builder used twice"))?;
        let (cf, index, _) = done
            .await
            .map_err(|_| io::Error::other("snapshot thread is gone"))??;
        let sm = self.sm.clone();
        let cur = Current {
            cf: cf.clone(),
            index,
            meta: self.meta.clone(),
        };
        tokio::task::spawn_blocking(move || sm.make_current(&cur))
            .await
            .map_err(io::Error::other)??;
        self.sm.inner.stats.snapshots_built.fetch_add(1, Relaxed);
        Ok(Snapshot {
            meta: self.meta.clone(),
            snapshot: SnapData {
                db: self.sm.inner.db.clone(),
                cf,
                index,
            },
        })
    }
}

impl RaftStateMachine<TypeConfig> for StateMachine {
    type SnapshotData = SnapData;
    type SnapshotBuilder = Builder;

    async fn applied_state(&mut self) -> Result<(Option<LogId>, StoredMembership), io::Error> {
        let s = self.inner.state.lock().unwrap();
        Ok((s.last, s.membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>> + Unpin + Send,
    {
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            let at = |sm: &StateMachine| *sm.inner.applied.borrow();
            let response = match &entry.payload {
                EntryPayload::Blank => Applied {
                    results: Vec::new(),
                    index: at(self),
                },
                EntryPayload::Normal(Cmd::Check(c)) => {
                    self.check(log_id.index(), c)?;
                    Applied {
                        results: Vec::new(),
                        index: at(self),
                    }
                }
                EntryPayload::Normal(Cmd::Load(load)) => {
                    let mut m = self.inner.machine.lock().unwrap();
                    if let Some(index) = load.reset {
                        m.reset_to(index);
                    }
                    for (k, v) in &load.objects {
                        load_object(&mut m, k, v)?;
                    }
                    m.publish_loaded();
                    let index = m.applied_index();
                    self.inner.applied.send_replace(index);
                    Applied {
                        results: Vec::new(),
                        index,
                    }
                }
                EntryPayload::Normal(Cmd::Batch(batch)) => {
                    // A batch that does not decode was never one this
                    // code proposed; refusing to go on is the only safe
                    // answer, for this replica and so for all of them.
                    let ops = batch.decode()?;
                    let mut m = self.inner.machine.lock().unwrap();
                    let results = m.apply(&ops);
                    let index = m.applied_index();
                    self.inner.applied.send_replace(index);
                    self.inner.stats.batches.fetch_add(1, Relaxed);
                    Applied::from_results(&results, index)
                }
                EntryPayload::Membership(mem) => {
                    self.inner.state.lock().unwrap().membership =
                        StoredMembership::new(Some(log_id), mem.clone());
                    Applied {
                        results: Vec::new(),
                        index: at(self),
                    }
                }
            };
            self.inner.state.lock().unwrap().last = Some(log_id);
            // The machine is published before the log position is: a
            // reader released by the position finds the state there.
            self.inner.applied_log.send_replace(log_id.index() + 1);
            if let Some(r) = responder {
                r.send(response);
            }
        }
        Ok(())
    }

    /// Called between applies, so the published index snapshot is the
    /// state as of the last applied log id; the snapshot thread pins it
    /// before this returns.
    async fn get_snapshot_builder(&mut self) -> Builder {
        let meta = {
            let s = self.inner.state.lock().unwrap();
            SnapshotMeta {
                last_log_id: s.last,
                last_membership: s.membership.clone(),
            }
        };
        let digest = self.inner.machine.lock().unwrap().digest();
        let (pinned_tx, pinned_rx) = mpsc::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let sent = self
            .inner
            .snap_jobs
            .lock()
            .unwrap()
            .send(SnapJob {
                pinned: pinned_tx,
                digest,
                done: done_tx,
            })
            .is_ok();
        if sent {
            let _ = pinned_rx.recv();
        }
        Builder {
            sm: self.clone(),
            meta,
            done: Some(done_rx),
        }
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta,
        snapshot: SnapData,
    ) -> Result<(), io::Error> {
        let sm = self.clone();
        let meta = meta.clone();
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let db = &sm.inner.db;
            let src = snapshot.db.cf_handle(&snapshot.cf).ok_or_else(|| {
                io::Error::other(format!("snapshot family {} is gone", snapshot.cf))
            })?;
            // The object set normally arrives in this replica's own
            // database (the transport writes it there). One that lives
            // in another database is copied in as it is loaded.
            let own = if Arc::ptr_eq(db, &snapshot.db) {
                None
            } else {
                let name = sm.fresh_family(snapshot.index);
                db.create_cf(&name, &db_options()).map_err(db_err)?;
                Some(name)
            };
            {
                let dst = own.as_ref().map(|n| db.cf_handle(n).expect("just created"));
                let mut batch = rocksdb::WriteBatch::default();
                let mut m = sm.inner.machine.lock().unwrap();
                m.reset_to(snapshot.index);
                for item in snapshot.db.iterator_cf(&src, IteratorMode::Start) {
                    let (k, v) = item.map_err(db_err)?;
                    load_object(&mut m, &k, &v)?;
                    if let Some(dst) = &dst {
                        batch.put_cf(dst, &k, &v);
                        if batch.size_in_bytes() >= 8 << 20 {
                            db.write(std::mem::take(&mut batch)).map_err(db_err)?;
                        }
                    }
                }
                db.write(batch).map_err(db_err)?;
                m.publish_loaded();
                sm.inner.applied.send_replace(m.applied_index());
                // Nothing recorded before describes this state.
                sm.inner.state.lock().unwrap().check = None;
            }
            drop(src);
            sm.make_current(&Current {
                cf: own.unwrap_or_else(|| snapshot.cf.clone()),
                index: snapshot.index,
                meta: meta.clone(),
            })?;
            let mut s = sm.inner.state.lock().unwrap();
            s.last = meta.last_log_id;
            s.membership = meta.last_membership.clone();
            let next = meta.last_log_id.map(|l| l.index() + 1).unwrap_or(0);
            sm.inner.applied_log.send_if_modified(|cur| {
                let grew = next > *cur;
                if grew {
                    *cur = next;
                }
                grew
            });
            sm.inner.stats.snapshots_installed.fetch_add(1, Relaxed);
            Ok(())
        })
        .await
        .map_err(io::Error::other)?
    }

    async fn get_current_snapshot(&mut self) -> Result<Option<Snapshot<SnapData>>, io::Error> {
        Ok(self.current()?.map(|c| Snapshot {
            meta: c.meta,
            snapshot: SnapData {
                db: self.inner.db.clone(),
                cf: c.cf,
                index: c.index,
            },
        }))
    }
}
