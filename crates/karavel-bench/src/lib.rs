//! Benchmark harness: drives upstream `scheduler_perf` workload shapes, the
//! k8s-1M node and pod shape, and the Phase 0 state machine measurements.
//! See `docs/ARCHITECTURE.md` §6 "Benchmarks" and the research references.

pub mod determinism;
pub mod gateway;
pub mod kwok;
pub mod leaseflood;
pub mod perf;
pub mod sampler;
pub mod state;
pub mod workload;

/// One line of durable-log statistics, if the store has a log.
pub fn log_line(store: &karavel_gateway::Store) -> Option<String> {
    use std::sync::atomic::Ordering::Relaxed;
    let l = store.log_stats.as_ref()?;
    let frames = l.frames.load(Relaxed).max(1);
    Some(format!(
        "log: frames={} bytes={}MiB fsync_avg={}us fsync_max={}us segments={} snapshots={} last_snapshot={}ms",
        l.frames.load(Relaxed),
        l.bytes.load(Relaxed) >> 20,
        l.fsync_ns_total.load(Relaxed) / frames / 1000,
        l.fsync_ns_max.load(Relaxed) / 1000,
        l.segments_started.load(Relaxed),
        store.stats.snapshots.load(Relaxed),
        store.stats.snapshot_ns_last.load(Relaxed) / 1_000_000,
    ))
}
