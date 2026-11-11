//! PodTopologySpread support: per-(selector, topology key) counters of
//! matching pods per topology domain, maintained by the applier on bind and
//! unbind, read relaxed by scheduler threads.
//!
//! Upstream recomputes these counts per pod in PreFilter by scanning every
//! pod (O(pods)). Here a "spread group" is registered once per distinct
//! (namespace, label selector, topology key) and its counters are kept
//! current, so a filter is one load per constraint. The group also keeps a
//! histogram of counts so the minimum over domains is O(1) for the applier's
//! own skew check.
//!
//! Counters are dense per domain. For a zone-like key that is a handful of
//! words; for `kubernetes.io/hostname` at 1M nodes it is 4 MB per group,
//! which is fine for tens of groups and a design question for thousands
//! (ARCHITECTURE.md §12).

use super::node::NodeTable;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::Mutex;

pub const NO_DOMAIN: u32 = u32::MAX;

pub struct SpreadGroup {
    /// Topology key id in `NodeTable::topology_keys`.
    pub key: u32,
    counts: Vec<AtomicU32>,
    /// Minimum count over domains, maintained by the applier.
    min: AtomicU32,
    /// Sum over domains.
    total: AtomicU32,
    /// `hist[c]` = number of domains whose count is `c`. Applier only.
    hist: Mutex<Vec<u32>>,
}

#[derive(Default)]
pub struct SpreadIndex {
    groups: Vec<SpreadGroup>,
}

impl SpreadIndex {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a group for `topology_key` (an id from
    /// `NodeTable::topology_keys`). Returns the group id.
    pub fn register(&mut self, nodes: &NodeTable, topology_key: u32) -> u32 {
        let domains = nodes.topology(topology_key).domains as usize;
        self.groups.push(SpreadGroup {
            key: topology_key,
            counts: (0..domains).map(|_| AtomicU32::new(0)).collect(),
            min: AtomicU32::new(0),
            total: AtomicU32::new(0),
            hist: Mutex::new(vec![domains as u32]),
        });
        (self.groups.len() - 1) as u32
    }

    /// Make room in every group for the domains its topology key has
    /// come to have since the group was registered (nodes are added to a
    /// running cluster; the benchmark's table is built once). A new
    /// domain holds no member, so it is the group's minimum. Between
    /// scheduling cycles only: nothing reads the counters meanwhile.
    pub fn sync_domains(&mut self, nodes: &NodeTable) {
        for g in &mut self.groups {
            let want = nodes.topology(g.key).domains as usize;
            let have = g.counts.len();
            if want > have {
                g.counts.extend((have..want).map(|_| AtomicU32::new(0)));
                let hist = g.hist.get_mut().unwrap();
                if hist.is_empty() {
                    hist.push(0);
                }
                hist[0] += (want - have) as u32;
                *g.min.get_mut() = 0;
            }
        }
    }

    #[inline]
    pub fn group(&self, g: u32) -> &SpreadGroup {
        &self.groups[g as usize]
    }

    #[inline]
    pub fn count(&self, g: u32, domain: u32) -> u32 {
        if domain == NO_DOMAIN {
            return 0;
        }
        self.groups[g as usize]
            .counts
            .get(domain as usize)
            .map_or(0, |c| c.load(Relaxed))
    }

    /// Minimum count over all domains of the group. O(1).
    #[inline]
    pub fn min(&self, g: u32) -> u32 {
        self.groups[g as usize].min.load(Relaxed)
    }

    /// The minimum a constraint's skew is measured from: the group's,
    /// unless the key has fewer domains than the constraint's
    /// `minDomains`, when it is 0 (upstream's "global minimum").
    #[inline]
    pub fn floor(&self, nodes: &NodeTable, c: &SpreadConstraint) -> u32 {
        if nodes.topology(self.groups[c.group as usize].key).domains < c.min_domains {
            0
        } else {
            self.min(c.group)
        }
    }

    /// Total members across all domains.
    #[inline]
    pub fn total(&self, g: u32) -> u32 {
        self.groups[g as usize].total.load(Relaxed)
    }

    /// Number of domains currently at the minimum count. Applier-maintained;
    /// scheduler threads read it to decide whether their pending proposals
    /// could have raised the minimum.
    pub fn domains_at_min(&self, g: u32) -> u32 {
        let grp = &self.groups[g as usize];
        let hist = grp.hist.lock().unwrap();
        hist.get(grp.min.load(Relaxed) as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Applier only.
    pub fn on_bind(&self, g: u32, domain: u32) {
        if domain == NO_DOMAIN {
            return;
        }
        let grp = &self.groups[g as usize];
        grp.total.fetch_add(1, Relaxed);
        let c = grp.counts[domain as usize].fetch_add(1, Relaxed) as usize;
        let mut hist = grp.hist.lock().unwrap();
        if hist.len() <= c + 1 {
            hist.resize(c + 2, 0);
        }
        hist[c] -= 1;
        hist[c + 1] += 1;
        let min = grp.min.load(Relaxed) as usize;
        if min == c && hist[c] == 0 {
            grp.min.store((c + 1) as u32, Relaxed);
        }
    }

    /// Applier only.
    pub fn on_unbind(&self, g: u32, domain: u32) {
        if domain == NO_DOMAIN {
            return;
        }
        let grp = &self.groups[g as usize];
        grp.total.fetch_sub(1, Relaxed);
        let c = grp.counts[domain as usize].fetch_sub(1, Relaxed) as usize;
        let mut hist = grp.hist.lock().unwrap();
        hist[c] -= 1;
        hist[c - 1] += 1;
        if (c - 1) < grp.min.load(Relaxed) as usize {
            grp.min.store((c - 1) as u32, Relaxed);
        }
    }
}

/// One `topologySpreadConstraints` entry, resolved against a registered group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SpreadConstraint {
    pub group: u32,
    pub max_skew: u32,
    /// `whenUnsatisfiable: DoNotSchedule`. `ScheduleAnyway` only scores.
    pub hard: bool,
    /// `minDomains`: while the topology key has fewer domains than this,
    /// the emptiest domain is taken to hold nothing. 0 or 1: off.
    pub min_domains: u32,
}
