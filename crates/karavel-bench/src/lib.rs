//! Benchmark harness: drives upstream `scheduler_perf` workload shapes, the
//! k8s-1M node and pod shape, and the Phase 0 state machine measurements.
//! See `docs/ARCHITECTURE.md` §6 "Benchmarks" and the research references.

pub mod certs;
pub mod cluster;
pub mod determinism;
pub mod gateway;
pub mod leaseflood;
pub mod perf;
pub mod sampler;
pub mod soak;
pub mod state;
pub mod workload;

/// Store sizing for the harnesses that serve external clients at scale
/// (`kwok`, `gateway`): the defaults are sized for the laptop runs, the
/// k8s-1M shape needs more (1M nodes + 1M pods is ~2M objects and ~2M
/// label/nodeName sets, past `StoreOpts::capacity`'s 1Mi default).
#[derive(clap::Args, Debug, Clone)]
pub struct StoreSize {
    /// Objects the indexes are sized for (each table gets 2× the slots).
    /// Default: 1Mi, or for `kwok` twice nodes + pods if that is larger.
    #[arg(long)]
    pub capacity: Option<usize>,
    /// Most arena memory in GiB (mapped lazily in 256 MiB chunks).
    #[arg(long, default_value_t = 64)]
    pub arena_gib: usize,
    /// Take a snapshot once this many MiB of log have been written since
    /// the last one: bounds what a restart replays.
    #[arg(long, default_value_t = 1024)]
    pub snapshot_log_mib: u64,
}

impl StoreSize {
    /// `StoreOpts` with this sizing; `objects` is the expected object count
    /// (0 if unknown) for the default capacity.
    pub fn opts(&self, objects: usize) -> karavel_gateway::StoreOpts {
        let d = karavel_gateway::StoreOpts::default();
        let chunks = (self.arena_gib << 30).div_ceil(d.arena_chunk_bytes).max(1);
        karavel_gateway::StoreOpts {
            capacity: self
                .capacity
                .unwrap_or_else(|| d.capacity.max(objects.saturating_mul(2))),
            arena_chunks: chunks,
            snapshot_log_bytes: (self.snapshot_log_mib << 20).max(1),
            ..d
        }
    }
}

/// One line of durable-log statistics, if the store has a log.
pub fn log_line(store: &karavel_gateway::Store) -> Option<String> {
    use std::sync::atomic::Ordering::Relaxed;
    let l = store.log_stats.as_ref()?;
    let frames = l.frames.load(Relaxed).max(1);
    Some(format!(
        "log: frames={} bytes={}MiB synced_write_avg={}us synced_write_max={}us snapshots={} last_snapshot={}ms",
        l.frames.load(Relaxed),
        l.bytes.load(Relaxed) >> 20,
        l.write_ns_total.load(Relaxed) / frames / 1000,
        l.write_ns_max.load(Relaxed) / 1000,
        store.stats.snapshots.load(Relaxed),
        store.stats.snapshot_ns_last.load(Relaxed) / 1_000_000,
    ))
}
