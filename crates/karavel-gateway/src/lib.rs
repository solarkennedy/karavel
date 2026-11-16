//! The south door: the kubelet-facing subset of the Kubernetes API, served
//! from the arena and the log so that stock kubelet and kwok work unchanged.
//! See `docs/ARCHITECTURE.md` §6b.
//!
//! Phase 0 cut: the API speaks JSON (and accepts protobuf bodies) over
//! HTTP or node mTLS; the store is an adapter over the state machine with
//! a JSON ↔ protobuf conversion at the arena boundary (`store.rs`).

pub mod api;
pub mod defaults;
pub mod etcd;
pub mod forward;
pub mod k8s_static;
pub mod leader;
pub mod lifecycle;
pub mod nodeauth;
pub mod proto;
pub mod proxy;
pub mod sched;
pub mod sdk;
pub mod selector;
pub mod smp;
pub mod store;
pub mod tls;

pub use api::{router, spawn_server, ServerHandle};
pub use etcd::spawn_etcd;
pub use forward::serve_replica_calls;
/// TLS between the replicas of a replicated store (`Replica::tls`).
pub use karavel_repl::TlsOpts as ReplicaTls;
pub use leader::Controllers;
pub use lifecycle::{Lifecycle, LifecycleOpts, LifecycleStats};
pub use proxy::{Proxy, ProxyConfig};
pub use sched::{LiveOpts, LiveScheduler, LiveStats};
pub use sdk::{spawn_sdk, SdkHandle};
pub use store::{Replica, Store, StoreOpts, EVENT, KINDS, LEASE, NAMESPACE, NODE, POD};
pub use tls::{spawn_tls_server, spawn_tls_server_with, DevCa, TlsConfig};
