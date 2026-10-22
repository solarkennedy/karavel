//! The south door: the kubelet-facing subset of the Kubernetes API, served
//! from the arena and the log so that stock kubelet and kwok work unchanged.
//! See `docs/ARCHITECTURE.md` §6b.
//!
//! Phase 0 cut: JSON over plain HTTP from an in-process store, enough for
//! stock kwok to register nodes, renew Leases, and report pod status.

pub mod api;
pub mod defaults;
pub mod proto;
pub mod selector;
pub mod smp;
pub mod store;
pub mod tls;

pub use api::{router, spawn_server};
pub use store::{Store, EVENT, KINDS, LEASE, NAMESPACE, NODE, POD};
pub use tls::{spawn_tls_server, DevCa, TlsConfig};
