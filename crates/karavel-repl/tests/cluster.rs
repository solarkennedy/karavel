//! Three replicas in one process, over real TCP on loopback and real
//! RocksDB directories: writes through the leader and through a
//! follower, a leader lost and replaced, a replica restarted, and one
//! left so far behind that it is caught up by snapshot.

use bytes::Bytes;
use karavel_core::state::{ApplyError, ArenaOpts, Key, MachineOpts, Op, Reader, KIND_POD};
use karavel_k8s_proto::k8s::io::api::core::v1 as core;
use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
use karavel_repl::{Divergence, MemberError, Node, ReadError, ReplOpts};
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

/// A loopback address nobody listens on, not handed out before: the
/// tests run side by side, and a port the kernel picked for one and saw
/// released is one it may pick for the next.
fn free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(0);
    // Below the range the kernel takes outgoing ports from, or a
    // connection made while a replica is down can sit on its address.
    let base = 10000 + (std::process::id() % 1000) as u16 * 16;
    loop {
        let port = base + NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let addr = format!("127.0.0.1:{port}");
        if std::net::TcpListener::bind(&addr).is_ok() {
            return addr;
        }
    }
}

/// A certificate authority for a cluster's replicas.
struct Ca {
    cert: rcgen::Certificate,
    key: rcgen::KeyPair,
}

impl Ca {
    fn new() -> Ca {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "test cluster CA");
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&key).unwrap();
        Ca { cert, key }
    }

    /// Replica `id`'s certificate and key, with the CA's certificate.
    fn replica(&self, id: u64) -> karavel_repl::TlsOpts {
        let mut params =
            rcgen::CertificateParams::new(vec![karavel_repl::tls::server_name(id)]).unwrap();
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.cert, &self.key).unwrap();
        karavel_repl::TlsOpts {
            ca_pem: self.cert.pem().into_bytes(),
            cert_pem: cert.pem().into_bytes(),
            key_pem: key.serialize_pem().into_bytes(),
        }
    }
}

struct Cluster {
    dir: PathBuf,
    peers: BTreeMap<u64, String>,
    nodes: BTreeMap<u64, (Node, Reader)>,
    keep_entries: u64,
    /// Replicas started to join the cluster, not to form it.
    joiners: std::collections::BTreeSet<u64>,
    /// With TLS between the replicas, certificates from this.
    ca: Option<Ca>,
}

impl Cluster {
    fn new(name: &str, keep_entries: u64) -> Cluster {
        Cluster::sized(name, keep_entries, 3)
    }

    fn sized(name: &str, keep_entries: u64, n: u64) -> Cluster {
        Cluster::build(name, keep_entries, n, None)
    }

    fn build(name: &str, keep_entries: u64, n: u64, ca: Option<Ca>) -> Cluster {
        let dir = std::env::temp_dir().join(format!("karavel-repl-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let peers = (1..=n).map(|id| (id, free_addr())).collect();
        let mut c = Cluster {
            dir,
            peers,
            nodes: BTreeMap::new(),
            keep_entries,
            joiners: Default::default(),
            ca,
        };
        for id in 1..=n {
            c.start(id);
        }
        c
    }

    /// Start a blank replica `id` that waits to be added, and have the
    /// leader add it.
    fn add(&mut self, id: u64) {
        self.peers.insert(id, free_addr());
        self.joiners.insert(id);
        self.start(id);
        let l = self.leader();
        self.node(l).add_replica(id, &self.peers[&id]).unwrap();
    }

    /// Wait for every running replica to know the voters as `want`.
    fn voters(&self, want: &[u64]) {
        let t = Instant::now();
        loop {
            let got: Vec<Vec<u64>> = self
                .nodes
                .values()
                .map(|(n, _)| n.members().voters.keys().copied().collect())
                .collect();
            if got.iter().all(|v| v == want) {
                return;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "voters {got:?}, wanted {want:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn start(&mut self, id: u64) {
        let n = self.try_start(id).expect("start");
        self.nodes.insert(id, n);
    }

    fn try_start(&mut self, id: u64) -> std::io::Result<(Node, Reader)> {
        let join = self.joiners.contains(&id);
        let mut o = ReplOpts::new(
            id,
            self.peers[&id].clone(),
            if join {
                BTreeMap::new()
            } else {
                self.peers
                    .iter()
                    .filter(|(p, _)| !self.joiners.contains(p))
                    .map(|(p, a)| (*p, a.clone()))
                    .collect()
            },
            self.dir.join(id.to_string()),
        );
        o.join = join;
        o.tls = self.ca.as_ref().map(|ca| ca.replica(id));
        o.heartbeat_ms = 50;
        o.election_ms = 250;
        o.keep_entries = self.keep_entries;
        o.propose_timeout = Duration::from_secs(8);
        o.read_timeout = Duration::from_millis(1500);
        // Checksums compared many times a second, in every test here:
        // through elections, restarts and snapshot installs a replica
        // that stops itself without cause fails the test it happens in.
        o.check_every = Some(Duration::from_millis(40));
        Node::start(o, machine_opts())
    }

    /// Have every running replica compare its state with the leader's
    /// and find no difference. A write moves the state, which makes the
    /// leader log two checks: one that records every replica's checksum
    /// after the write, and one that compares them.
    fn checked(&self) {
        static TICK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let before: BTreeMap<u64, u64> = self
            .nodes
            .iter()
            .map(|(id, (node, _))| (*id, node.status().checks))
            .collect();
        let tick = TICK.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.node(self.leader())
            .propose(&[put(&format!("tick{tick}"), "n0", None)])
            .unwrap();
        let t = Instant::now();
        loop {
            let st: Vec<_> = self.nodes.values().map(|(n, _)| n.status()).collect();
            for s in &st {
                assert_eq!(s.diverged, None, "replica {} stopped itself", s.id);
            }
            if st
                .iter()
                .all(|s| s.checks >= before[&s.id] + 2 && s.checks_compared >= 1)
            {
                return;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "no checks compared: {st:?}"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    fn wait_diverged(&self, id: u64) -> Divergence {
        let t = Instant::now();
        loop {
            if let Some(d) = self.node(id).diverged() {
                return d;
            }
            assert!(
                t.elapsed() < Duration::from_secs(10),
                "replica {id} did not notice: {:?}",
                self.node(id).status()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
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
        for (id, (n, _)) in &self.nodes {
            assert_eq!(n.diverged(), None, "replica {id} stopped itself");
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
    // own log and catches up on what it missed. It comes back as a
    // follower: the replica that leads goes on leading, in the same
    // term, through the return and for a while after (several election
    // timeouts).
    let term = c.node(leader2).status().term;
    c.start(leader);
    let state = c.converged(last);
    assert_eq!(state.len(), 53);
    let t = Instant::now();
    while t.elapsed() < Duration::from_millis(1500) {
        let st = c.node(leader2).status();
        assert!(
            c.node(leader2).is_leader() && st.term == term,
            "the returning replica disturbed the leader: {st:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(c.node(leader).status().term, term);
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
    // Every replica, rebuilt from its own disk, holds the leader's state.
    c.checked();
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
    // The purge follows the snapshot, on both: whichever leads when the
    // absent one returns no longer has the entries it missed.
    let t = Instant::now();
    while c
        .nodes
        .values()
        .any(|(n, _)| n.status().purged_log_index.is_none())
    {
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
    // The objects are visible a moment before the install is recorded
    // as done (the snapshot is made current on disk after the machine
    // is published).
    let t = Instant::now();
    while c
        .node(away)
        .sm_stats
        .snapshots_installed
        .load(std::sync::atomic::Ordering::Relaxed)
        < 1
    {
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "caught up without a snapshot: {:?}",
            c.nodes
                .values()
                .map(|(n, _)| n.status())
                .collect::<Vec<_>>()
        );
        std::thread::sleep(Duration::from_millis(5));
    }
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
    // The replica built from a snapshot holds the leader's state, and
    // the snapshots the other two took added up as they were read.
    c.checked();
    for (id, (n, _)) in &c.nodes {
        let scrubs = n.sm_stats.scrubs.load(std::sync::atomic::Ordering::Relaxed);
        assert!(*id == away || scrubs >= 1, "replica {id}");
    }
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

/// A replica whose state is not the leader's finds out from the log and
/// stops: an object nobody proposed appears in one follower's machine.
/// It stops applying, answering and voting, leaves a marker and will not
/// start beside it; the other two carry on. With the marker removed it
/// rebuilds from its own snapshot and log, which were never wrong here,
/// and passes the checks again.
#[test]
fn a_replica_that_differs_stops() {
    let mut c = Cluster::new("differs", 2000);
    let leader = c.leader();
    let victim = c.follower();
    let mut last = 0;
    for i in 0..20 {
        let r = c
            .node(leader)
            .propose(&[put(&format!("p{i}"), "n1", Some(0))])
            .unwrap();
        last = *r[0].as_ref().unwrap();
    }
    c.converged(last);
    c.checked();

    c.node(victim).with_machine_for_test(|m| {
        m.load(&key("ghost"), 7, &pod("ghost", "n9", 64)).unwrap();
        m.publish_loaded();
    });
    assert!(c.reader(victim).rv(&key("ghost")).is_some());
    // The checksum travels when the state moves.
    c.node(leader)
        .propose(&[put("after", "n1", Some(0))])
        .unwrap();
    let d = c.wait_diverged(victim);
    assert!(matches!(d, Divergence::FromLeader { .. }), "{d}");
    assert!(d.to_string().contains("differs from the leader"));

    // It no longer takes writes or serves a linearizable read.
    assert!(c.node(victim).propose(&[put("x", "n1", None)]).is_err());
    assert!(c
        .node(victim)
        .read_barrier_blocking(Some(Duration::from_millis(500)))
        .is_err());
    // The others are untouched and go on, checks included.
    let marker = c.dir.join(victim.to_string()).join("DIVERGED");
    assert!(std::fs::read_to_string(&marker)
        .unwrap()
        .contains("differs from the leader"));
    c.stop(victim);
    let leader = c.leader();
    let r = c
        .node(leader)
        .propose(&[put("more", "n1", Some(0))])
        .unwrap();
    last = *r[0].as_ref().unwrap();
    c.converged(last);
    c.checked();

    // It will not start beside the marker.
    let e = c.try_start(victim).err().expect("refused").to_string();
    assert!(e.contains("stopped itself"), "{e}");
    // An operator who removes it gets a replica rebuilt from disk and
    // checked like any other.
    std::fs::remove_file(&marker).unwrap();
    c.start(victim);
    let state = c.converged(c.reader(leader).index());
    assert!(!state.contains_key(&(KIND_POD, "default".into(), "ghost".into())));
    let r = c
        .node(victim)
        .propose(&[put("again", "n1", Some(0))])
        .unwrap();
    c.converged(*r[0].as_ref().unwrap());
    c.checked();
}

/// An object whose bytes change under a replica (memory, not the log)
/// is found two ways: when the object is next replaced, because the
/// checksum gives up what is in the arena and not what was put there;
/// and when a snapshot re-reads every object and they no longer add up.
#[test]
fn a_changed_object_is_found() {
    let c = Cluster::new("changed", 2000);
    let leader = c.leader();
    let followers: Vec<u64> = c.nodes.keys().copied().filter(|i| *i != leader).collect();
    let r = c
        .node(leader)
        .propose(&[put("a", "n1", Some(0)), put("b", "n1", Some(0))])
        .unwrap();
    c.converged(*r[1].as_ref().unwrap());
    c.checked();
    let flip = |id: u64, name: &str| {
        let r = c.reader(id);
        let e = r.entry(&key(name)).unwrap();
        // The test's own exclusivity: nothing reads this object now.
        unsafe { r.arena.bytes_mut(e.offset)[10] ^= 0x40 };
    };

    // Found by its own snapshot.
    flip(followers[0], "b");
    let _ = c.node(followers[0]).snapshot();
    let d = c.wait_diverged(followers[0]);
    assert!(matches!(d, Divergence::FromItself { .. }), "{d}");

    // Found against the leader once the object is replaced.
    flip(followers[1], "a");
    assert_eq!(c.node(followers[1]).diverged(), None);
    c.node(leader).propose(&[put("a", "n2", None)]).unwrap();
    let d = c.wait_diverged(followers[1]);
    assert!(matches!(d, Divergence::FromLeader { .. }), "{d}");
    assert_eq!(c.node(leader).diverged(), None);
}

/// The application's own calls between replicas: a request answered by
/// the callee's handler, many at once; a stream of frames that ends when
/// the handler ends it; and one the caller hangs up on, which the
/// handler's sender sees as closed.
#[test]
fn application_calls_and_streams() {
    let c = Cluster::new("app", 2000);
    let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let closed2 = closed.clone();
    c.node(1).serve_app(
        Arc::new(|req| [b"echo:".as_slice(), &req].concat()),
        Arc::new(move |req| {
            let (tx, rx) = tokio::sync::mpsc::channel(8);
            let closed = closed2.clone();
            tokio::runtime::Handle::current().spawn(async move {
                let _ = tx.send(b"first".to_vec()).await;
                if req == b"forever" {
                    tx.closed().await;
                    closed.store(true, std::sync::atomic::Ordering::Relaxed);
                } else {
                    for i in 0..3u8 {
                        let _ = tx.send(vec![i]).await;
                    }
                }
            });
            rx
        }),
    );
    let ttl = Duration::from_secs(5);
    assert_eq!(
        c.node(2).app_call(1, b"a".to_vec(), ttl).unwrap(),
        b"echo:a"
    );
    std::thread::scope(|s| {
        for t in 0..8u8 {
            let n = c.node(if t % 2 == 0 { 2 } else { 3 });
            s.spawn(move || {
                for i in 0..200u8 {
                    assert_eq!(
                        n.app_call(1, vec![t, i], ttl).unwrap(),
                        [b"echo:".as_slice(), &[t, i]].concat()
                    );
                }
            });
        }
    });
    // A replica with no handler says so.
    assert!(c.node(1).app_call(2, b"a".to_vec(), ttl).is_err());

    let mut rx = c.node(3).app_stream(1, b"three".to_vec(), ttl);
    let mut got = Vec::new();
    while let Some(f) = rx.blocking_recv() {
        got.push(f);
    }
    assert_eq!(got, vec![b"first".to_vec(), vec![0u8], vec![1], vec![2]]);
    // No such replica, or nobody there: the stream just ends.
    assert!(c
        .node(3)
        .app_stream(9, vec![], ttl)
        .blocking_recv()
        .is_none());

    let mut rx = c.node(3).app_stream(1, b"forever".to_vec(), ttl);
    assert_eq!(rx.blocking_recv().unwrap(), b"first");
    drop(rx);
    let t = Instant::now();
    while !closed.load(std::sync::atomic::Ordering::Relaxed) {
        assert!(
            t.elapsed() < Duration::from_secs(5),
            "the handler never saw the hang-up"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// The cluster's replicas change while it runs: one is added (sent the
/// state, then given a vote), a follower cannot do it, a lost replica is
/// replaced under a new id, the leader is removed and the rest elect
/// another, and what is left restarts from disk knowing who it is. Every
/// step under writes, the replicas' states compared after each, and
/// their checksums through the log throughout.
#[test]
fn membership_changes() {
    let mut c = Cluster::new("members", 2000);
    let mut n = 0u32;
    let mut write = |c: &Cluster, via: u64| -> u64 {
        n += 1;
        let r = c
            .node(via)
            .propose(&[put(&format!("m{n}"), "n1", Some(0))])
            .unwrap();
        *r[0].as_ref().unwrap()
    };
    let l = c.leader();
    for _ in 0..20 {
        write(&c, l);
    }

    // A fourth replica, blank: caught up and voting when `add` returns.
    c.add(4);
    c.voters(&[1, 2, 3, 4]);
    let last = write(&c, 4);
    let state = c.converged(last);
    assert_eq!(state.len(), 21);
    assert!(c.node(4).members().learners.is_empty());
    // Adding it again is nothing; a follower is not the one to ask.
    c.node(c.leader()).add_replica(4, &c.peers[&4]).unwrap();
    let f = c.follower();
    assert!(matches!(
        c.node(f).add_replica(9, "127.0.0.1:1"),
        Err(MemberError::NotLeader(Some(_)))
    ));
    assert!(matches!(
        c.node(f).remove_replica(4),
        Err(MemberError::NotLeader(Some(_)))
    ));

    // A replica is lost for good. Its replacement comes under a new id,
    // and then the lost one is removed.
    let lost = c.follower();
    c.stop(lost);
    let l = c.leader();
    write(&c, l);
    c.add(5);
    c.node(c.leader()).remove_replica(lost).unwrap();
    let mut voters: Vec<u64> = vec![1, 2, 3, 4, 5];
    voters.retain(|v| *v != lost);
    c.voters(&voters);
    let last = write(&c, 5);
    c.converged(last);
    c.checked();

    // The leader is removed: it hands over, and is stopped.
    let old = c.leader();
    c.node(old).remove_replica(old).unwrap();
    c.stop(old);
    voters.retain(|v| *v != old);
    let l = c.leader();
    assert_ne!(l, old);
    c.voters(&voters);
    let last = write(&c, l);
    c.converged(last);
    assert_eq!(c.nodes.len(), 3);

    // Removing a replica that is not there is nothing; the last voter
    // cannot be removed (shown on a cluster of one below).
    c.node(l).remove_replica(old).unwrap();

    // The three that are left restart from disk and are the cluster.
    let ids: Vec<u64> = c.nodes.keys().copied().collect();
    for id in &ids {
        c.stop(*id);
    }
    for id in &ids {
        c.start(*id);
    }
    c.voters(&voters);
    let l = c.leader();
    let last = write(&c, l);
    let state = c.converged(last);
    assert_eq!(
        state.len() as u32,
        n + state.keys().filter(|k| k.2.starts_with("tick")).count() as u32
    );
    c.checked();
}

/// One replica is a cluster; two more make it one that survives the
/// loss of the first.
#[test]
fn grows_from_one() {
    let mut c = Cluster::sized("grow", 2000, 1);
    let r = c.node(1).propose(&[put("a", "n1", Some(0))]).unwrap();
    assert_eq!(r, vec![Ok(1)]);
    assert!(matches!(
        c.node(1).remove_replica(1),
        Err(MemberError::Refused(_))
    ));
    c.add(2);
    c.add(3);
    c.voters(&[1, 2, 3]);
    let r = c.node(3).propose(&[put("b", "n1", Some(0))]).unwrap();
    c.converged(*r[0].as_ref().unwrap());
    c.checked();
    c.stop(1);
    let l = c.leader();
    let r = c.node(l).propose(&[put("c", "n1", Some(0))]).unwrap();
    let state = c.converged(*r[0].as_ref().unwrap());
    assert!(state.contains_key(&(KIND_POD, "default".into(), "a".into())));
    assert!(state.contains_key(&(KIND_POD, "default".into(), "c".into())));
}

/// TLS between the replicas: the cluster does everything it did (writes
/// through leader and follower, a failover, the old leader's return, a
/// fourth replica sent the state and given a vote), and a caller without
/// a certificate from the cluster's CA is not answered: one from another
/// CA, one with no TLS at all. Nor is a replica answered for when the
/// certificate at its address is another replica's.
#[test]
fn replicas_speak_tls() {
    let mut c = Cluster::build("tls", 2000, 3, Some(Ca::new()));
    let leader = c.leader();
    let follower = c.follower();
    let r = c.node(leader).propose(&[put("a", "n1", Some(0))]).unwrap();
    assert_eq!(r, vec![Ok(1)]);
    let r = c
        .node(follower)
        .propose(&[put("b", "n1", Some(0))])
        .unwrap();
    assert_eq!(r, vec![Ok(2)]);
    c.converged(2);
    c.node(follower)
        .read_barrier_blocking(Some(Duration::from_secs(2)))
        .unwrap();
    c.stop(leader);
    let l2 = c.leader();
    let r = c.node(l2).propose(&[put("c", "n1", Some(0))]).unwrap();
    let last = *r[0].as_ref().unwrap();
    c.start(leader);
    c.converged(last);
    c.add(4);
    c.voters(&[1, 2, 3, 4]);
    let r = c.node(4).propose(&[put("d", "n1", Some(0))]).unwrap();
    let state = c.converged(*r[0].as_ref().unwrap());
    assert_eq!(state.len(), 4);
    c.checked();

    // The application's calls go the same way.
    let target = c.leader();
    let friend = c.follower();
    c.node(target).serve_app(
        Arc::new(|req| [b"echo:".as_slice(), &req].concat()),
        Arc::new(|_| tokio::sync::mpsc::channel(1).1),
    );
    let ttl = Duration::from_secs(3);
    assert_eq!(
        c.node(friend).app_call(target, b"x".to_vec(), ttl).unwrap(),
        b"echo:x"
    );

    // Strangers, each started knowing only where the target is.
    let stranger = |name: &str, id: u64, at: (u64, String), tls: Option<karavel_repl::TlsOpts>| {
        let mut o = ReplOpts::new(
            id,
            free_addr(),
            [at].into_iter().collect(),
            c.dir.join(format!("stranger-{name}")),
        );
        o.join = true;
        o.tls = tls;
        Node::start(o, machine_opts()).expect("start").0
    };
    let there = (target, c.peers[&target].clone());
    let other_ca = stranger("other-ca", 91, there.clone(), Some(Ca::new().replica(91)));
    assert!(other_ca.app_call(target, b"x".to_vec(), ttl).is_err());
    let no_tls = stranger("no-tls", 92, there.clone(), None);
    assert!(no_tls.app_call(target, b"x".to_vec(), ttl).is_err());
    // One of the cluster's own certificates is answered...
    let ca = c.ca.as_ref().unwrap();
    let own = stranger("own", 93, there, Some(ca.replica(93)));
    assert_eq!(own.app_call(target, b"x".to_vec(), ttl).unwrap(), b"echo:x");
    // ...but a replica is not taken for another: told that the target's
    // number lives at the friend's address, it finds the friend's
    // certificate there and stops.
    let wrong = stranger(
        "wrong-name",
        94,
        (target, c.peers[&friend].clone()),
        Some(ca.replica(94)),
    );
    let e = wrong.app_call(target, b"x".to_vec(), ttl).unwrap_err();
    assert!(
        e.to_string().to_lowercase().contains("certificate")
            || e.to_string().to_lowercase().contains("name"),
        "{e}"
    );
    for n in [other_ca, no_tls, own, wrong] {
        n.shutdown();
    }
    // None of that disturbed the cluster.
    let l = c.leader();
    let r = c.node(l).propose(&[put("e", "n1", Some(0))]).unwrap();
    c.converged(*r[0].as_ref().unwrap());
}

/// A single-node store, written the way the single-node gateway writes
/// one (`karavel_core::state::log`), in `dir`: creates, replaces and
/// deletes, a snapshot in the middle, frames after it. Returns what a
/// reader saw at the end.
fn single_node_store(dir: &std::path::Path) -> (u64, State) {
    use karavel_core::state::log::{recover, snapshot, LogOpts};
    let (mut m, r, mut log, _) = recover(LogOpts::new(dir), machine_opts()).unwrap();
    let handle = log.handle();
    let mut write = |m: &mut karavel_core::state::Machine, ops: Vec<Op>| {
        log.append(m.applied_index() + 1, &ops).unwrap();
        m.apply(&ops);
    };
    for i in 0..300 {
        write(&mut m, vec![put(&format!("s{i}"), "n1", Some(0))]);
    }
    for i in 0..50 {
        write(
            &mut m,
            vec![
                put(&format!("s{i}"), "n2", None),
                Op::Delete {
                    key: key(&format!("s{}", 299 - i)),
                    expected_rv: None,
                },
            ],
        );
    }
    snapshot(&handle, &r).unwrap();
    // A large object, so the import takes more than one chunk.
    for i in 0..40 {
        write(
            &mut m,
            vec![Op::Put {
                key: key(&format!("big{i}")),
                expected_rv: Some(0),
                bytes: pod(&format!("big{i}"), "n3", 200_000),
            }],
        );
    }
    write(&mut m, vec![put("s7", "n4", None)]);
    dump(&r)
}

/// A directory holding a single-node store, started as the one replica
/// of a new cluster, is taken over: every object at the version it had,
/// the next write at the next version. It is done once (a restart finds
/// a replica's directory and nothing else), a start that dies half way
/// begins again and ends the same, and the cluster then grows like any
/// other, the new replicas receiving what was taken over.
#[test]
fn a_single_node_store_becomes_a_replica() {
    let mut c = Cluster::sized("import", 2000, 0);
    c.peers.insert(1, free_addr());
    let dir = c.dir.join("1");
    let (index, before) = single_node_store(&dir);
    assert_eq!(before.len(), 300 - 50 + 40);
    assert!(karavel_core::state::log::is_single_node_store(&dir));

    // It does not start as part of something bigger...
    let mut o = ReplOpts::new(
        1,
        c.peers[&1].clone(),
        [(1, c.peers[&1].clone()), (2, free_addr())].into(),
        &dir,
    );
    let e = Node::start(o.clone(), machine_opts())
        .err()
        .expect("refused");
    assert!(e.to_string().contains("single-node store"), "{e}");
    // ...and a start that dies after the first chunk of two leaves it to
    // begin again.
    o.peers = [(1, c.peers[&1].clone())].into();
    o.import_fail_after = Some(1);
    let e = Node::start(o, machine_opts()).err().expect("stopped");
    assert!(e.to_string().contains("stopped by the test"), "{e}");
    assert!(karavel_core::state::log::is_single_node_store(&dir));

    c.start(1);
    assert_eq!(dump(c.reader(1)), (index, before.clone()));
    assert!(!karavel_core::state::log::is_single_node_store(&dir));
    let r = c.node(1).propose(&[put("after", "n1", Some(0))]).unwrap();
    assert_eq!(r, vec![Ok(index + 1)]);
    let r = c.node(1).propose(&[put("s7", "n5", Some(index))]).unwrap();
    assert_eq!(r, vec![Ok(index + 2)]);

    // Again from disk: a replica's directory, the same state.
    let (_, with_two_more) = dump(c.reader(1));
    c.stop(1);
    c.start(1);
    c.converged(index + 2);
    assert_eq!(dump(c.reader(1)), (index + 2, with_two_more.clone()));

    // And it grows.
    c.add(2);
    c.add(3);
    c.voters(&[1, 2, 3]);
    let state = c.converged(index + 2);
    assert!(state == with_two_more);
    c.checked();
    c.stop(1);
    let l = c.leader();
    let r = c
        .node(l)
        .propose(&[put("without-1", "n1", Some(0))])
        .unwrap();
    c.converged(*r[0].as_ref().unwrap());
}
