//! Phase 0 measurement 1: the scheduler against a synthetic node table.
//!
//! Workload shapes follow upstream `scheduler_perf` templates (see
//! `research/scheduler_perf benchmark reference.md`) and the k8s-1M run (see
//! `research/k8s-1m kwok simulator reference.md`). Throughput is reported the
//! way `scheduler_perf` reports it, plus a plain pods/s over the run.

use clap::{Parser, ValueEnum};
use karavel_bench::sampler::{Sampler, Summary};
use karavel_bench::workload::{self, Shape};
use karavel_core::sched::{
    num_feasible_nodes_to_find, MemBinder, Scheduler, SchedulerConfig, SpreadIndex,
};
use std::time::Instant;

#[derive(Parser, Debug)]
#[command(name = "karavel-bench", about = "Karavel Phase 0 benchmarks")]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(clap::Subcommand, Debug)]
enum Cmd {
    /// Scheduler throughput on a synthetic node table.
    Sched(SchedArgs),
    /// Run upstream scheduler_perf workloads from their performance-config.yaml.
    Perf(PerfArgs),
    /// The gateway in-process with a fleet of nodes simulated by stock
    /// kwok, spawned here or run elsewhere (Phase 0 measurement 3).
    Cluster(karavel_bench::cluster::ClusterArgs),
    /// Lease renewals from a Rust client against the in-process gateway.
    Leaseflood(karavel_bench::leaseflood::FloodArgs),
    /// Serve the gateway alone for external clients (kubelet, kubectl).
    Gateway(karavel_bench::gateway::GatewayArgs),
    /// State machine: applier throughput, flip time, RSS (Phase 0 measurement 2).
    State(karavel_bench::state::StateArgs),
    /// Two replicas fed one log, diffed after every window (Phase 0 measurement 5).
    Determinism(karavel_bench::determinism::DeterminismArgs),
    /// Long-running churn against a durable gateway with stock kwok (and
    /// any real kubelet pointed at it), invariants checked throughout.
    Soak(karavel_bench::soak::SoakArgs),
    /// Mint a dev CA, serving cert and client kubeconfigs for a stock
    /// control plane or a kwok fleet.
    Certs(karavel_bench::certs::CertsArgs),
}

#[derive(clap::Args, Debug)]
struct PerfArgs {
    /// performance-config.yaml files or topic directories (default: all vendored topics).
    #[arg(long)]
    config: Vec<std::path::PathBuf>,
    /// Upstream -perf-scheduling-label-filter: comma list, +label required, -label excluded.
    #[arg(long, default_value = "performance")]
    labels: String,
    /// Only workloads whose "TestCase/Workload" name contains this.
    #[arg(long)]
    only: Option<String>,
    #[arg(long, default_value_t = 0)]
    threads: usize,
    #[arg(long, default_value_t = 256)]
    batch: usize,
}

#[derive(clap::Args, Debug)]
struct SchedArgs {
    /// Node and pod template.
    #[arg(long, value_enum, default_value_t = ShapeArg::Basic)]
    shape: ShapeArg,
    #[arg(long, default_value_t = 5000)]
    nodes: usize,
    /// Pods scheduled before measurement starts (scheduler_perf `initPods`).
    #[arg(long, default_value_t = 1000)]
    init_pods: usize,
    /// Pods scheduled during measurement (scheduler_perf `measurePods`).
    #[arg(long, default_value_t = 10000)]
    measure_pods: usize,
    #[arg(long, default_value_t = 0)]
    threads: usize,
    /// percentageOfNodesToScore; 0 = upstream adaptive default.
    #[arg(long, default_value_t = 0)]
    pct: u8,
    /// minFeasibleNodesToFind.
    #[arg(long, default_value_t = 100)]
    min_feasible: u32,
    #[arg(long, default_value_t = 256)]
    batch: usize,
    /// Round-robin `topology.kubernetes.io/zone` values across nodes.
    #[arg(long, default_value_t = 3)]
    zones: u32,
}

#[derive(ValueEnum, Clone, Copy, Debug)]
enum ShapeArg {
    /// scheduler_perf SchedulingBasic: 4 cpu / 32Gi / 110 pods; pods 100m / 500Mi.
    Basic,
    /// scheduler_perf SchedulingNodeAffinity: as basic, pods require zone In [zone1, zone2]; nodes zone1.
    Affinity,
    /// k8s-1M: 32 cpu / 256Gi / 32 pods, kwok taint; pods no requests, tolerate it.
    K8s1m,
    /// scheduler_perf TopologySpreading: maxSkew 5 on zone, DoNotSchedule.
    Spread,
    /// Spread on kubernetes.io/hostname with maxSkew 1.
    SpreadHost,
}

fn main() {
    let args = Args::parse();
    match args.cmd {
        Cmd::Sched(a) => sched(a),
        Cmd::Perf(a) => perf(a),
        Cmd::Cluster(a) => karavel_bench::cluster::run(a),
        Cmd::Leaseflood(a) => karavel_bench::leaseflood::run(a),
        Cmd::Gateway(a) => karavel_bench::gateway::run(a),
        Cmd::State(a) => karavel_bench::state::run(a),
        Cmd::Determinism(a) => karavel_bench::determinism::run(a),
        Cmd::Soak(a) => karavel_bench::soak::run(a),
        Cmd::Certs(a) => karavel_bench::certs::run(a),
    }
}

fn perf(a: PerfArgs) {
    use karavel_bench::perf::Runner;
    let threads = if a.threads == 0 {
        SchedulerConfig::default().threads
    } else {
        a.threads
    };
    let runner = Runner {
        cfg: SchedulerConfig {
            threads,
            batch: a.batch,
            ..Default::default()
        },
    };
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("scheduler_perf");
    let configs: Vec<std::path::PathBuf> = if a.config.is_empty() {
        [
            "misc",
            "affinity",
            "topology_spreading",
            "default_preemption",
            "volumes",
            "batching",
        ]
        .iter()
        .map(|t| root.join(t).join("performance-config.yaml"))
        .collect()
    } else {
        a.config
            .iter()
            .map(|p| {
                if p.is_dir() {
                    p.join("performance-config.yaml")
                } else {
                    p.clone()
                }
            })
            .collect()
    };
    let mut results = Vec::new();
    for c in &configs {
        results.extend(runner.run_file(c, &a.labels, a.only.as_deref()));
    }
    println!(
        "threads={threads} batch={} label-filter={}",
        a.batch, a.labels
    );
    println!(
        "{:<62} {:>7} {:>8} {:>10} {:>10} {:>9}  verdict",
        "workload", "nodes", "pods", "pods/s", "sampled", "threshold"
    );
    for r in &results {
        let name = format!("{}/{}", r.test_case, r.workload);
        let sampled = r
            .sampled
            .map(|s| format!("{:.0}", s.average))
            .unwrap_or_else(|| "-".into());
        let thr = r
            .threshold
            .map(|t| format!("{t:.0}"))
            .unwrap_or_else(|| "-".into());
        match &r.unsupported {
            Some(u) => println!(
                "{:<62} {:>7} {:>8} {:>10} {:>10} {:>9}  unsupported: {}",
                name, r.nodes, "-", "-", "-", thr, u
            ),
            None => println!(
                "{:<62} {:>7} {:>8} {:>10.0} {:>10} {:>9}  {}{}",
                name,
                r.nodes,
                r.measured_pods,
                r.plain_pods_per_s,
                sampled,
                thr,
                r.verdict(),
                if r.rejections > 0 {
                    format!(" [{} apply rejections]", r.rejections)
                } else {
                    String::new()
                }
            ),
        }
    }
}

fn sched(a: SchedArgs) {
    let shape = match a.shape {
        ShapeArg::Basic => Shape::Basic,
        ShapeArg::Affinity => Shape::Affinity,
        ShapeArg::K8s1m => Shape::K8s1m,
        ShapeArg::Spread => Shape::Spread,
        ShapeArg::SpreadHost => Shape::SpreadHost,
    };
    let threads = if a.threads == 0 {
        SchedulerConfig::default().threads
    } else {
        a.threads
    };
    let cfg = SchedulerConfig {
        percentage_of_nodes_to_score: a.pct,
        min_feasible_nodes_to_find: a.min_feasible,
        threads,
        batch: a.batch,
        ..Default::default()
    };

    let t0 = Instant::now();
    let (nt, mut pt) = workload::build_nodes(shape, a.nodes, a.zones);
    let mut sp = SpreadIndex::new();
    let init = workload::build_pods(shape, &nt, &mut pt, &mut sp, 0, a.init_pods, false);
    let measure = workload::build_pods(
        shape,
        &nt,
        &mut pt,
        &mut sp,
        a.init_pods as u32,
        a.measure_pods,
        true,
    );
    eprintln!(
        "built {} nodes, {} init + {} measure pods in {:.2?}",
        nt.len(),
        init.len(),
        measure.len(),
        t0.elapsed()
    );
    let num_to_find = num_feasible_nodes_to_find(nt.len() as u32, a.pct, a.min_feasible);
    eprintln!(
        "config: threads={} batch={} percentageOfNodesToScore={} minFeasibleNodesToFind={} -> numFeasibleNodesToFind={}",
        threads, a.batch, a.pct, a.min_feasible, num_to_find
    );

    let binder = MemBinder::new(&nt, &sp, a.init_pods + a.measure_pods);
    let sched = Scheduler::new(&nt, &pt, &sp, cfg);

    if !init.is_empty() {
        let s = sched.run(&init, &binder);
        eprintln!(
            "init: {} scheduled, {} unschedulable, {} rejections in {:.2?}",
            s.scheduled, s.unschedulable, s.rejected, s.elapsed
        );
    }

    let counter = binder.applied_counter();
    let sampler = Sampler::start(move || counter.load(std::sync::atomic::Ordering::Relaxed));
    let stats = sched.run(&measure, &binder);
    let samples = sampler.stop();
    nt.verify_no_overcommit()
        .expect("applier let a node overcommit");
    let skew = workload::max_skew(shape, &nt, &sp, &binder, a.init_pods as u32, a.measure_pods);

    let plain = stats.scheduled as f64 / stats.elapsed.as_secs_f64();
    let mut lat = stats.attempt_ns.clone();
    lat.sort_unstable();
    let p = |q: f64| {
        lat.get(((lat.len() as f64 * q) as usize).min(lat.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0)
    };

    println!(
        "shape={:?} nodes={} init_pods={} measure_pods={} threads={}",
        a.shape,
        nt.len(),
        init.len(),
        measure.len(),
        threads
    );
    println!(
        "scheduled={} unschedulable={} apply_rejections={} elapsed={:.3?}",
        stats.scheduled, stats.unschedulable, stats.rejected, stats.elapsed
    );
    println!("pods/s (whole run)            {:>12.0}", plain);
    match Summary::from_samples(&samples) {
        Some(s) => {
            println!("SchedulingThroughput Average  {:>12.0}  (scheduler_perf sampler, {} samples)", s.average, s.n);
            println!("SchedulingThroughput Perc50   {:>12.0}", s.p50);
            println!("SchedulingThroughput Perc90   {:>12.0}", s.p90);
            println!("SchedulingThroughput Perc95   {:>12.0}", s.p95);
            println!("SchedulingThroughput Perc99   {:>12.0}", s.p99);
        }
        None => println!("SchedulingThroughput: run too short for 1 s samples (scheduler_perf would report none)"),
    }
    println!(
        "attempt latency p50={}ns p90={}ns p99={}ns max={}ns",
        p(0.5),
        p(0.9),
        p(0.99),
        lat.last().copied().unwrap_or(0)
    );
    if let Some((skew, max_skew)) = skew {
        println!(
            "topology skew observed={} allowed={} {}",
            skew,
            max_skew,
            if skew <= max_skew { "OK" } else { "VIOLATED" }
        );
    }
}
