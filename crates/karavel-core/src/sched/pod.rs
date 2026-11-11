use super::intern::Interner;
use super::node::{Effect, Resources, Taint};
use super::spread::SpreadConstraint;

/// A `v1.Toleration` reduced to what matching needs. `key == None` tolerates
/// every taint (operator Exists with empty key); `value == None` is operator
/// Exists; `effect == None` matches every effect.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Toleration {
    pub key: Option<String>,
    pub value: Option<String>,
    pub effect: Option<Effect>,
}

impl Toleration {
    pub fn tolerates(&self, t: &Taint) -> bool {
        if let Some(e) = self.effect {
            if e != t.effect {
                return false;
            }
        }
        match &self.key {
            None => true,
            Some(k) if *k != t.key => false,
            Some(_) => match &self.value {
                None => true,
                Some(v) => *v == t.value,
            },
        }
    }
}

/// Every taint with effect NoSchedule/NoExecute must be tolerated; this is
/// upstream's `TaintToleration` filter. PreferNoSchedule only affects score.
pub fn tolerates_all(tolerations: &[Toleration], taints: &[Taint]) -> bool {
    taints
        .iter()
        .filter(|t| t.effect != Effect::PreferNoSchedule)
        .all(|t| tolerations.iter().any(|tol| tol.tolerates(t)))
}

/// Number of PreferNoSchedule taints the pod does not tolerate (for scoring).
pub fn untolerated_prefer_no_schedule(tolerations: &[Toleration], taints: &[Taint]) -> u32 {
    taints
        .iter()
        .filter(|t| t.effect == Effect::PreferNoSchedule)
        .filter(|t| !tolerations.iter().any(|tol| tol.tolerates(t)))
        .count() as u32
}

/// What the scheduler needs from a `v1.Pod`: requests, the required node
/// selector terms (AND of terms, each term an OR over `key=value` ids, which
/// covers `nodeSelector` and required `nodeAffinity` with `In` operators),
/// the preferred node affinity terms with weights, and the toleration set.
#[derive(Debug, Clone)]
pub struct PodRequest {
    pub id: u32,
    pub req: Resources,
    pub required: Vec<Vec<u32>>,
    /// The nodes a requirement `required` cannot express leaves (node
    /// affinity with several terms, or operators other than `In`),
    /// worked out by whoever built the request; `None`: all of them.
    pub eligible: Option<std::sync::Arc<roaring::RoaringBitmap>>,
    pub preferred: Vec<(u32, i32)>,
    pub toleration_set: u32,
    /// `topologySpreadConstraints`, each resolved to a registered group.
    pub spread: Vec<SpreadConstraint>,
    /// Groups whose membership this pod satisfies (spread selectors it
    /// matches, affinity-term selectors it matches, affinity terms it
    /// carries), i.e. the counters the applier increments when it is bound.
    pub member_of: Vec<u32>,
    /// The pod's own `podAffinity` / `podAntiAffinity` terms.
    pub affinity: Vec<AffinityTerm>,
    /// Existing pods' terms whose selector this pod matches (the symmetric
    /// side), expressed against the term's carrier group.
    pub sym: Vec<SymTerm>,
}

/// One of the pod's own inter-pod affinity terms. `group` counts pods that
/// match the term's selector per topology domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AffinityTerm {
    pub group: u32,
    pub anti: bool,
    /// Required (filter) when `Some(None)`-less; weight for preferred terms.
    pub weight: Option<i32>,
    /// The pod matches its own selector: upstream lets a required affinity
    /// term be satisfied by the pod itself when no other pod matches.
    pub self_match: bool,
}

/// An existing pods' term this pod matches. `group` counts pods *carrying*
/// the term per domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SymTerm {
    pub group: u32,
    pub anti: bool,
    pub weight: Option<i32>,
}

/// Interned toleration sets, shared by all scheduler threads.
#[derive(Debug, Default)]
pub struct PodTable {
    pub toleration_sets: Interner<Vec<Toleration>>,
}

impl PodTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn intern_tolerations(&mut self, mut t: Vec<Toleration>) -> u32 {
        t.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        self.toleration_sets.intern(t)
    }
}
