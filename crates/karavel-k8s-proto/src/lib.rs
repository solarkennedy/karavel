//! Kubernetes API types as prost messages, generated from the upstream
//! `generated.proto` files vendored under `proto/` at the version recorded in
//! `proto/VERSION`.
//!
//! Module paths mirror the proto packages: `k8s::io::api::core::v1::Pod`,
//! `k8s::io::apimachinery::pkg::apis::meta::v1::ObjectMeta`, and so on.
//!
//! The arena stores exactly these bytes (ARCHITECTURE.md §5). On the wire,
//! Kubernetes wraps them in the `runtime.Unknown` envelope behind a four-byte
//! magic prefix; see [`envelope`].

#![allow(clippy::all)]
#![allow(rustdoc::all)]

/// The serialized `FileDescriptorSet` of every vendored proto, for dynamic
/// decoding (the gateway's protobuf request path).
pub const DESCRIPTORS: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.bin"));

pub mod k8s {
    pub mod io {
        pub mod api {
            pub mod core {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.core.v1.rs"));
                }
            }
            pub mod apps {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.apps.v1.rs"));
                }
            }
            pub mod batch {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.batch.v1.rs"));
                }
            }
            pub mod coordination {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.coordination.v1.rs"));
                }
            }
            pub mod discovery {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.discovery.v1.rs"));
                }
            }
            pub mod events {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.events.v1.rs"));
                }
            }
            pub mod networking {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.networking.v1.rs"));
                }
            }
            pub mod node {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.node.v1.rs"));
                }
            }
            pub mod policy {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.policy.v1.rs"));
                }
            }
            pub mod storage {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.storage.v1.rs"));
                }
            }
            pub mod authentication {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.authentication.v1.rs"));
                }
            }
            pub mod certificates {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.certificates.v1.rs"));
                }
            }
            pub mod resource {
                pub mod v1 {
                    include!(concat!(env!("OUT_DIR"), "/k8s.io.api.resource.v1.rs"));
                }
            }
            pub mod scheduling {
                pub mod v1alpha3 {
                    include!(concat!(
                        env!("OUT_DIR"),
                        "/k8s.io.api.scheduling.v1alpha3.rs"
                    ));
                }
            }
        }
        pub mod apimachinery {
            pub mod pkg {
                pub mod apis {
                    pub mod meta {
                        pub mod v1 {
                            include!(concat!(
                                env!("OUT_DIR"),
                                "/k8s.io.apimachinery.pkg.apis.meta.v1.rs"
                            ));
                        }
                    }
                }
                pub mod runtime {
                    // `runtime/schema/generated.proto` declares no messages, so
                    // prost emits nothing for it.
                    include!(concat!(
                        env!("OUT_DIR"),
                        "/k8s.io.apimachinery.pkg.runtime.rs"
                    ));
                }
                pub mod api {
                    pub mod resource {
                        include!(concat!(
                            env!("OUT_DIR"),
                            "/k8s.io.apimachinery.pkg.api.resource.rs"
                        ));
                    }
                }
                pub mod util {
                    pub mod intstr {
                        include!(concat!(
                            env!("OUT_DIR"),
                            "/k8s.io.apimachinery.pkg.util.intstr.rs"
                        ));
                    }
                }
            }
        }
    }
}

pub mod envelope {
    //! The Kubernetes protobuf wire framing: a 4-byte magic prefix followed by
    //! a `runtime.Unknown` message whose `raw` field holds the object bytes.
    //! Stock clients (kubelet, client-go with the protobuf content type) send
    //! and expect exactly this.

    /// `k8s\0`, the prefix every `application/vnd.kubernetes.protobuf` body starts with.
    pub const MAGIC: [u8; 4] = [0x6b, 0x38, 0x73, 0x00];
}

#[cfg(test)]
mod smoke_test;
