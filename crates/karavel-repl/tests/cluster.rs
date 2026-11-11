//! Three replicas in one process, over real TCP on loopback and real
//! RocksDB directories: writes through the leader and through a
//! follower, a leader lost and replaced, a replica restarted, and one
//! left so far behind that it is caught up by snapshot.

use bytes::Bytes;
use karavel_core::state::{ApplyError, ArenaOpts, Key, MachineOpts, Op, Reader, KIND_POD};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
use karavel_repl::{Node, ReadError, ReplOpts};
use prost::Message;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn pod(name: &str, node: &str, filler: usize) -> Bytes {
    core::Pod {
        metadata: Some(meta::ObjectMeta {
            name: Some(name.into()),
            namespace: Some("default".into()),
            labels: [("app".to_string(), "web".to_string())]
                .into_iter()
                .collect(),
            annotations: [("filler".to_string(), "x".repeat(filler))]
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

fn put(name: &str, node: &str, expected: Option<u64>) -> Op {
    Op::Put {
        key: key(name),
        expected_rv: expected,
        bytes: pod(name, node, 64),
    }
}

fn machine_opts() -> MachineOpts {
    MachineOpts {
        arena: ArenaOpts {
            chunk_size: 1 << 24,
            max_chunks: 16,
            hugepages: false,
            shared: false,
        },
        ring_capacity: 1 << 12,
        capacity: 1 << 16,
        first_index: 1,
    }
}

type State = BTreeMap<(u8, String, String), (u64, Vec<u8>)>;

/// Everything a reader can see: every object, its version, its bytes.
fn dump(r: &Reader) -> (u64, State) {
    let mut out = State::new();
    let _g = r.pin();
    let snap = r.snapshot();
    r.scan_at(snap, |ik, b, rv| {
        let ns = r.interner.resolve(ik.ns).unwrap().to_string();
        let name = r.interner.resolve(ik.name).unwrap().to_string();
        out.insert((ik.kind, ns, name), (rv, b.to_vec()));
    });
    (snap.index, out)
}

struct Cluster {
    dir: PathBuf,
    peers: BTreeMap<u64, String>,
    nodes: BTreeMap<u64, (Node, Reader)>,
    keep_entries: u64,
}

impl Cluster {
    fn new(name: &str, keep_entries: u64) -> Cluster {
        let dir = std::env::temp_dir().join(format!("karavel-repl-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let peers = (1..=3u64)
            .map(|id| {
                let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
                (id, l.local_addr().unwrap().to_string())
            })
            .collect();
        let mut c = Cluster {
            dir,
            peers,
            nodes: BTreeMap::new(),
            keep_entries,
        };
        for id in 1..=3 {
            c.start(id);
        }
        c
    }

    fn start(&mut self, id: u64) {
        let mut o = ReplOpts::new(
            id,
            self.peers[&id].clone(),
            self.peers.clone(),
            self.dir.join(id.to_string()),
        );
        o.heartbeat_ms = 50;
        o.election_ms = 250;
        o.keep_entries = self.keep_entries;
        o.propose_timeout = Duration::from_secs(8);
        o.read_timeout = Duration::from_millis(1500);
        self.nodes
            .insert(id, Node::start(o, machine_opts()).expect("start"));
    }

    fn stop(&mut self, id: u64) {
        self.nodes.remove(&id).unwrap().0.shutdown();
    }

    fn leader(&self) -> u64 {
        let t = Instant::now();
        loop {
            for (id, (n, _)) in &self.nodes {
                if n.is_leader() {
                    return *id;
                }
            }
            assert!(t.elapsed() < Duration::from_secs(15), "no leader");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn follower(&self) -> u64 {
        let l = self.leader();
        *self.nodes.keys().find(|id| **id != l).unwrap()
    }

    fn node(&self, id: u64) -> &Node {
        &self.nodes[&id].0
    }

    fn reader(&self, id: u64) -> &Reader {
        &self.nodes[&id].1
    }

    /// Wait until every running replica has applied `version`, then
    /// check they hold exactly the same objects at the same versions.
    fn converged(&self, version: u64) -> State {
        let t = Instant::now();
        while self.nodes.values().any(|(_, r)| r.index() < version) {
            assert!(
                t.elapsed() < Duration::from_secs(20),
                "replicas did not reach {version}: {:?}",
                self.nodes
                    .values()
                    .map(|(n, _)| n.status())
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let mut dumps = self.nodes.iter().map(|(id, (_, r))| (*id, dump(r)));
        let (first_id, (first_index, first)) = dumps.next().unwrap();
        for (id, (index, state)) in dumps {
            assert_eq!(
                index, first_index,
                "replicas {first_id} and {id} are at different indexes"
            );
            assert!(
                state == first,
                "replicas {first_id} and {id} differ at index {index}"
            );
        }
        first
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        for (_, (n, _)) in std::mem::take(&mut self.nodes) {
            n.shutdown();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn writes_failover_restart() {
    let mut c = Cluster::new("failover", 2000);
    let leader = c.leader();
    let follower = c.follower();

    // Through the leader: versions are the operation indexes, 1 and 2.
    let r = c
        .node(leader)
        .propose(&[put("a", "n1", Some(0)), put("b", "n1", Some(0))])
        .unwrap();
    assert_eq!(r, vec![Ok(1), Ok(2)]);
    // Through a follower: forwarded, applied in the same order
    // everywhere, and visible on that follower when the call returns.
    let r = c
        .node(follower)
        .propose(&[
            put("c", "n2", Some(0)),
            put("a", "n2", Some(1)),
            put("b", "n2", Some(7)),
        ])
        .unwrap();
    assert_eq!(
        r,
        vec![Ok(3), Ok(4), Err(ApplyError::Conflict { current: 2 })]
    );
    assert_eq!(c.reader(follower).rv(&key("a")), Some(4));
    assert!(c.node(follower).status().applied >= 4);
    let state = c.converged(4);
    assert_eq!(state.len(), 3);

    // The leader goes away. The other two elect one of themselves and
    // nothing acknowledged is missing.
    c.stop(leader);
    let leader2 = c.leader();
    assert_ne!(leader2, leader);
    for (_, r) in c.nodes.values() {
        assert_eq!(r.rv(&key("a")), Some(4));
        assert_eq!(r.rv(&key("c")), Some(3));
    }
    let mut last = 0;
    for i in 0..50 {
        let via = if i % 2 == 0 { leader2 } else { c.follower() };
        let r = c
            .node(via)
            .propose(&[put(&format!("p{i}"), "n3", Some(0))])
            .unwrap();
        last = *r[0].as_ref().unwrap();
    }
    assert_eq!(last, 54);
    c.converged(last);

    // The old leader comes back with its directory: it rebuilds from its
    // own log and catches up on what it missed.
    c.start(leader);
    let state = c.converged(last);
    assert_eq!(state.len(), 53);
    assert_eq!(c.reader(leader).stats.live.get(KIND_POD), 53);

    // And the whole cluster restarts: every replica rebuilds from disk.
    for id in 1..=3 {
        c.stop(id);
    }
    for id in 1..=3 {
        c.start(id);
    }
    let l = c.leader();
    let r = c.node(l).propose(&[put("after", "n1", Some(0))]).unwrap();
    assert_eq!(r, vec![Ok(55)]);
    let state = c.converged(55);
    assert_eq!(state.len(), 54);
}

#[test]
fn lagging_replica_catches_up_by_snapshot() {
    // Keep no log behind a snapshot, so a replica that was away has to
    // be sent one.
    let mut c = Cluster::new("snapshot", 0);
    let leader = c.leader();
    let away = c.follower();
    let mut last = 0;
    for i in 0..20 {
        let r = c
            .node(leader)
            .propose(&[put(&format!("early{i}"), "n1", Some(0))])
            .unwrap();
        last = *r[0].as_ref().unwrap();
    }
    c.converged(last);
    // A watch cursor on the replica that will be away, at its position.
    let cursor = c.reader(away).index();
    assert_eq!(cursor, 20);

    c.stop(away);
    let leader = c.leader();
    for i in 0..200 {
        let ops: Vec<Op> = (0..5)
            .map(|j| put(&format!("late{i}-{j}"), "n2", Some(0)))
            .collect();
        let r = c.node(leader).propose(&ops).unwrap();
        assert!(r.iter().all(Result::is_ok));
    }
    // Delete some of what the absent replica still has.
    let dels: Vec<Op> = (0..10)
        .map(|i| Op::Delete {
            key: key(&format!("early{i}")),
            expected_rv: None,
        })
        .collect();
    let r = c.node(leader).propose(&dels).unwrap();
    last = *r[9].as_ref().unwrap();
    for id in c.nodes.keys().copied().collect::<Vec<_>>() {
        c.node(id).snapshot().unwrap();
    }
    // The purge follows the snapshot.
    let t = Instant::now();
    while c.node(leader).status().purged_log_index.is_none() {
        assert!(
            t.elapsed() < Duration::from_secs(10),
            "log not purged: {:?}",
            c.node(leader).status()
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    c.start(away);
    let state = c.converged(last);
    assert_eq!(state.len(), 20 + 1000 - 10);
    assert!(
        c.node(away)
            .sm_stats
            .snapshots_installed
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1
    );
    assert_eq!(c.reader(away).stats.live.get(KIND_POD), 1010);
    assert_eq!(c.reader(away).pods_on_node("n2").len(), 1000);
    assert_eq!(c.reader(away).rv(&key("early3")), None);
    // Writes go on after it, through the replica that was caught up.
    let r = c.node(away).propose(&[put("z", "n9", Some(0))]).unwrap();
    assert_eq!(r, vec![Ok(last + 1)]);
    c.converged(last + 1);
    // The cursor from before the snapshot is behind the ring: its owner
    // is told to list again rather than handed a history with a hole.
    let mut recs = Vec::new();
    assert!(c.reader(away).records_after(cursor, 10, &mut recs).is_err());
}

/// A read behind the barrier sees every write acknowledged before it,
/// on whichever replica it is made; a replica that cannot reach a
/// quorum refuses rather than answer from what it has.
#[test]
fn linearizable_reads() {
    let mut c = Cluster::new("reads", 2000);
    let leader = c.leader();
    let followers: Vec<u64> = c.nodes.keys().copied().filter(|id| *id != leader).collect();
    c.node(leader).propose(&[put("r", "n0", Some(0))]).unwrap();

    // Write through one replica, read at once on each of the others.
    // Without the barrier the followers are a few entries behind as
    // often as not.
    let mut behind_without = 0;
    let mut version = 1;
    for i in 0..300u64 {
        let via = [leader, followers[0], followers[1]][(i % 3) as usize];
        let r = c
            .node(via)
            .propose(&[put("r", &format!("n{i}"), None)])
            .unwrap();
        version = *r[0].as_ref().unwrap();
        for id in c.nodes.keys() {
            if c.reader(*id).rv(&key("r")) != Some(version) {
                behind_without += 1;
            }
        }
        for id in c.nodes.keys() {
            c.node(*id).read_barrier_blocking(None).unwrap();
            assert_eq!(
                c.reader(*id).rv(&key("r")),
                Some(version),
                "replica {id} read behind the barrier and missed a write acknowledged through {via}"
            );
        }
    }
    println!("reads without the barrier that were behind: {behind_without} of 900");

    // Many readers at once share rounds.
    let rounds0 = c
        .node(followers[0])
        .read_rounds
        .load(std::sync::atomic::Ordering::Relaxed);
    std::thread::scope(|s| {
        for _ in 0..64 {
            s.spawn(|| {
                for _ in 0..20 {
                    c.node(followers[0]).read_barrier_blocking(None).unwrap();
                }
            });
        }
    });
    let rounds = c
        .node(followers[0])
        .read_rounds
        .load(std::sync::atomic::Ordering::Relaxed)
        - rounds0;
    assert!(
        rounds < 1280,
        "1280 reads took {rounds} rounds: nothing was shared"
    );

    // The leader alone: it still holds the data and still believes it
    // leads for a while, but it cannot prove it, so it does not answer.
    c.stop(followers[0]);
    c.stop(followers[1]);
    let t = Instant::now();
    assert_eq!(
        c.node(leader).read_barrier_blocking(None),
        Err(ReadError::NoQuorum)
    );
    assert!(t.elapsed() < Duration::from_secs(4));
    assert_eq!(c.reader(leader).rv(&key("r")), Some(version));

    // One follower back is a quorum again.
    c.start(followers[0]);
    let t = Instant::now();
    while c.node(followers[0]).read_barrier_blocking(None).is_err() {
        assert!(
            t.elapsed() < Duration::from_secs(15),
            "no quorum after a follower returned"
        );
    }
    assert_eq!(c.reader(followers[0]).rv(&key("r")), Some(version));
    let l = c.leader();
    c.node(l).read_barrier_blocking(None).unwrap();
}
