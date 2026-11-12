//! Faults on purpose, for the checker (`hack/repl/lincheck.sh`).
//!
//! Off, and nothing but one failed lookup of an environment variable at
//! start, unless `KARAVEL_FAULTS` names a directory. Then the files in
//! it are read every few milliseconds and say what is broken:
//!
//! - `drop-<from>-<to>`: requests replica `from` sends to replica `to`
//!   go nowhere. The caller's side stalls and times out, the callee's
//!   side does not answer what did get through, and a stream between
//!   them ends. Both directions (`drop-1-2` and `drop-2-1`) are a cut
//!   link; one alone is a replica that can hear and not be heard.
//! - `slow-disk-<id>`: a number of milliseconds replica `id`'s log waits
//!   before each sync, as a disk that is dying or shared does.
//!
//! What a process pause or a kill cannot show: a replica that is alive,
//! serving its clients, and cut off from some or all of the others.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Mutex, OnceLock};
use std::time::Duration;

pub struct Faults {
    dropped: Mutex<HashSet<(u64, u64)>>,
    /// Per replica id (below 64): milliseconds before each log sync.
    slow_disk: [AtomicU64; 64],
}

static FAULTS: OnceLock<Option<&'static Faults>> = OnceLock::new();

/// The faults in force, if this process was started to have any.
pub fn get() -> Option<&'static Faults> {
    *FAULTS.get_or_init(|| {
        let dir = PathBuf::from(std::env::var_os("KARAVEL_FAULTS")?);
        let faults: &'static Faults = Box::leak(Box::new(Faults {
            dropped: Mutex::new(HashSet::new()),
            slow_disk: std::array::from_fn(|_| AtomicU64::new(0)),
        }));
        std::thread::Builder::new()
            .name("faults".into())
            .spawn(move || loop {
                let mut dropped = HashSet::new();
                let mut slow = [0u64; 64];
                for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    if let Some(link) = name.strip_prefix("drop-") {
                        if let Some((from, to)) = link.split_once('-') {
                            if let (Ok(from), Ok(to)) = (from.parse(), to.parse()) {
                                dropped.insert((from, to));
                            }
                        }
                    } else if let Some(id) = name.strip_prefix("slow-disk-") {
                        if let Ok(id) = id.parse::<usize>() {
                            let ms = std::fs::read_to_string(entry.path())
                                .ok()
                                .and_then(|s| s.trim().parse().ok())
                                .unwrap_or(0);
                            if id < 64 {
                                slow[id] = ms;
                            }
                        }
                    }
                }
                *faults.dropped.lock().unwrap() = dropped;
                for (i, ms) in slow.iter().enumerate() {
                    faults.slow_disk[i].store(*ms, Relaxed);
                }
                std::thread::sleep(Duration::from_millis(20));
            })
            .ok()?;
        eprintln!(
            "FAULTS: taking faults from {}",
            std::env::var("KARAVEL_FAULTS").unwrap_or_default()
        );
        Some(faults)
    })
}

/// Whether requests from `from` to `to` are being dropped.
pub fn dropped(from: u64, to: u64) -> bool {
    get().is_some_and(|f| f.dropped.lock().unwrap().contains(&(from, to)))
}

/// How long replica `id`'s log is to wait before a sync.
pub fn disk_delay(id: u64) -> Duration {
    match get() {
        Some(f) if id < 64 => Duration::from_millis(f.slow_disk[id as usize].load(Relaxed)),
        _ => Duration::ZERO,
    }
}
