//! Benchmark harness: drives upstream `scheduler_perf` workloads (parsed from
//! their YAML verbatim), the k8s-1M node and pod shape, and the Phase 0 state
//! machine measurements. See `docs/ARCHITECTURE.md` §6 "Benchmarks" and
//! `research/scheduler_perf benchmark reference.md`.
