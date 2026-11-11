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
    decode, encode, Applied, LogId, Snapshot, SnapshotMeta, StoredMembership, TypeConfig,
};
use futures_util::{Stream, TryStreamExt};
use karavel_core::state::log::{db_err, db_options, load_object, write_object_set, Db};
use karavel_core::state::{Machine, Reader};
use openraft::entry::RaftEntry;
use openraft::storage::{EntryResponder, RaftSnapshotBuilder, RaftStateMachine};
use openraft::EntryPayload;
use rocksdb::{IteratorMode, WriteOptions};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Instant;
use tokio::sync::{oneshot, watch};

pub const SNAP_PREFIX: &str = "snap-";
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
}

struct Applied_ {
    last: Option<LogId>,
    membership: StoredMembership,
}

type Built = io::Result<(String, u64, u64)>;

struct SnapJob {
    /// Signalled once the epoch is pinned and the index snapshot taken.
    pinned: mpsc::Sender<()>,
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
}

#[derive(Clone)]
pub struct StateMachine {
    inner: Arc<Inner>,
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
    ) -> (StateMachine, watch::Receiver<u64>) {
        let (applied, applied_rx) = watch::channel(machine.applied_index());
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
                        .map(|(objects, _)| (name, snap.index, objects));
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
                    }),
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
                EntryPayload::Normal(batch) => {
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
        let (pinned_tx, pinned_rx) = mpsc::channel();
        let (done_tx, done_rx) = oneshot::channel();
        let sent = self
            .inner
            .snap_jobs
            .lock()
            .unwrap()
            .send(SnapJob {
                pinned: pinned_tx,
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
