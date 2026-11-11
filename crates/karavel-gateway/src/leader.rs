//! What only the leader runs (ARCHITECTURE.md §4, §6): the scheduler and
//! the node lifecycle controller. Both are proposers that decide from
//! soft state the leader alone has (bindings in flight, Lease renewals),
//! so on a replicated store they run where [`Store::leading`] holds and
//! nowhere else. They are started when it becomes true and stopped when
//! it stops being true; each start builds its state from the store as
//! it then is, which for the lifecycle controller is the fresh grace
//! period every node gets from a new leader. On a store that is not a
//! replica this is one start, at once.

use crate::{Lifecycle, LifecycleOpts, LiveOpts, LiveScheduler, Store};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

type Running = Arc<Mutex<Option<(LiveScheduler, Lifecycle)>>>;

pub struct Controllers {
    running: Running,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
    /// Times the controllers have been started here.
    pub starts: Arc<AtomicU64>,
}

impl Controllers {
    /// `live` and `life` make the options for each start.
    pub fn spawn(
        store: Arc<Store>,
        live: impl Fn() -> LiveOpts + Send + 'static,
        life: impl Fn() -> LifecycleOpts + Send + 'static,
    ) -> Controllers {
        let running: Running = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let starts = Arc::new(AtomicU64::new(0));
        let (r, s, n) = (running.clone(), stop.clone(), starts.clone());
        let handle = std::thread::Builder::new()
            .name("controllers".into())
            .spawn(move || {
                while !s.load(Relaxed) {
                    let leading = store.leading();
                    let is_running = r.lock().unwrap().is_some();
                    if leading && !is_running {
                        let pair = (
                            LiveScheduler::spawn(store.clone(), live()),
                            Lifecycle::spawn(store.clone(), life()),
                        );
                        *r.lock().unwrap() = Some(pair);
                        n.fetch_add(1, Relaxed);
                    } else if !leading && is_running {
                        let pair = r.lock().unwrap().take();
                        if let Some((sched, life)) = pair {
                            sched.stop();
                            life.stop();
                        }
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                let pair = r.lock().unwrap().take();
                if let Some((sched, life)) = pair {
                    sched.stop();
                    life.stop();
                }
            })
            .expect("controllers thread");
        Controllers {
            running,
            stop,
            handle: Some(handle),
            starts,
        }
    }

    /// Run `f` on the controllers if they are running here.
    pub fn with<R>(&self, f: impl FnOnce(&LiveScheduler, &Lifecycle) -> R) -> Option<R> {
        self.running.lock().unwrap().as_ref().map(|(s, l)| f(s, l))
    }
}

impl Drop for Controllers {
    fn drop(&mut self) {
        self.stop.store(true, Relaxed);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}
