//! Reproduces `scheduler_perf`'s throughput collector (`util.go`): a 1 s
//! ticker samples the count of scheduled pods; the first non-zero sample is
//! discarded as a start-up outlier; intervals with no newly scheduled pods are
//! not recorded as zero but folded into the next non-zero interval, whose rate
//! is appended once per skipped interval plus one. Average is the mean of the
//! samples; percentiles are nearest-rank.

use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

pub struct Sampler {
    stop: Arc<AtomicBool>,
    handle: JoinHandle<Vec<f64>>,
}

impl Sampler {
    pub fn start<F>(count: F) -> Self
    where
        F: Fn() -> u64 + Send + 'static,
    {
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = stop.clone();
        let handle = std::thread::spawn(move || {
            let mut samples = Vec::new();
            let mut last_count = count();
            let mut last_time = Instant::now();
            let mut skipped = 0usize;
            let mut seen_nonzero = false;
            loop {
                let deadline = last_time + Duration::from_secs(1) * (skipped as u32 + 1);
                while Instant::now() < deadline {
                    if stop2.load(Relaxed) {
                        return samples;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                let now = Instant::now();
                let c = count();
                let new = c - last_count;
                if new == 0 {
                    skipped += 1;
                    continue;
                }
                if !seen_nonzero {
                    seen_nonzero = true;
                } else {
                    let rate = new as f64 / now.duration_since(last_time).as_secs_f64();
                    for _ in 0..=skipped {
                        samples.push(rate);
                    }
                }
                skipped = 0;
                last_count = c;
                last_time = now;
            }
        });
        Sampler { stop, handle }
    }

    pub fn stop(self) -> Vec<f64> {
        self.stop.store(true, Relaxed);
        self.handle.join().unwrap()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Summary {
    pub n: usize,
    pub average: f64,
    pub p50: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
}

impl Summary {
    pub fn from_samples(samples: &[f64]) -> Option<Summary> {
        if samples.is_empty() {
            return None;
        }
        let mut s = samples.to_vec();
        s.sort_by(|a, b| a.partial_cmp(b).unwrap());
        // nearest-rank, as upstream's dataItem percentiles.
        let pct = |q: f64| {
            let rank = ((q * s.len() as f64).ceil() as usize).clamp(1, s.len());
            s[rank - 1]
        };
        Some(Summary {
            n: s.len(),
            average: s.iter().sum::<f64>() / s.len() as f64,
            p50: pct(0.50),
            p90: pct(0.90),
            p95: pct(0.95),
            p99: pct(0.99),
        })
    }
}
