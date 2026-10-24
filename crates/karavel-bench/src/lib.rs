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
