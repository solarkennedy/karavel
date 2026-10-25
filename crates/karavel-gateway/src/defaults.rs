//! Pod defaulting as `k8s.io/kubernetes/pkg/apis/core/v1/defaults.go`
//! does it on create. kubelet relies on these being set (it panics on a
//! nil `enableServiceLinks`, for one). In the design the north door's
//! apiserver machinery applies them; Phase 0 harnesses inject pods into
//! the store directly, so the store applies the subset kubelet reads.

use serde_json::{json, Value};

fn set_default(obj: &mut Value, key: &str, v: Value) {
    if let Some(m) = obj.as_object_mut() {
        if !m.contains_key(key) || m[key].is_null() {
            m.insert(key.to_string(), v);
        }
    }
}

fn container_defaults(c: &mut Value) {
    let image = c["image"].as_str().unwrap_or("");
    let latest = !image.contains(':') || image.ends_with(":latest");
    set_default(
        c,
        "imagePullPolicy",
        Value::String(if latest { "Always" } else { "IfNotPresent" }.into()),
    );
    set_default(c, "terminationMessagePath", json!("/dev/termination-log"));
    set_default(c, "terminationMessagePolicy", json!("File"));
    set_default(c, "resources", json!({}));
    if let Some(ports) = c["ports"].as_array_mut() {
        for p in ports {
            set_default(p, "protocol", json!("TCP"));
        }
    }
    if let Some(envs) = c["env"].as_array_mut() {
        for e in envs {
            if let Some(f) = e.pointer_mut("/valueFrom/fieldRef") {
                set_default(f, "apiVersion", json!("v1"));
            }
        }
    }
}

pub fn pod(v: &mut Value) {
    if !v["spec"].is_object() {
        v["spec"] = json!({});
    }
    let spec = &mut v["spec"];
    set_default(spec, "restartPolicy", json!("Always"));
    set_default(spec, "dnsPolicy", json!("ClusterFirst"));
    set_default(spec, "enableServiceLinks", json!(true));
    set_default(spec, "terminationGracePeriodSeconds", json!(30));
    set_default(spec, "schedulerName", json!("default-scheduler"));
    set_default(spec, "securityContext", json!({}));
    set_default(spec, "preemptionPolicy", json!("PreemptLowerPriority"));
    set_default(spec, "priority", json!(0));
    // DefaultTolerationSeconds admission: 300 s on the not-ready and
    // unreachable NoExecute taints unless the pod tolerates them itself.
    if !spec["tolerations"].is_array() {
        spec["tolerations"] = json!([]);
    }
    for key in [
        "node.kubernetes.io/not-ready",
        "node.kubernetes.io/unreachable",
    ] {
        let has = spec["tolerations"].as_array().unwrap().iter().any(|t| {
            let effect = t["effect"].as_str().unwrap_or("");
            (effect.is_empty() || effect == "NoExecute")
                && (t["key"] == key
                    || (t["key"].as_str().unwrap_or("").is_empty() && t["operator"] == "Exists"))
        });
        if !has {
            spec["tolerations"].as_array_mut().unwrap().push(json!({
                "key": key, "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300
            }));
        }
    }
    for key in ["containers", "initContainers", "ephemeralContainers"] {
        if let Some(cs) = spec[key].as_array_mut() {
            for c in cs {
                container_defaults(c);
            }
        }
    }
    if let Some(vols) = spec["volumes"].as_array_mut() {
        for vol in vols {
            if vol.get("emptyDir").is_some_and(|e| e.is_null()) {
                vol["emptyDir"] = json!({});
            }
            if let Some(s) = vol.pointer_mut("/secret") {
                set_default(s, "defaultMode", json!(420));
            }
            if let Some(c) = vol.pointer_mut("/configMap") {
                set_default(c, "defaultMode", json!(420));
            }
            if let Some(p) = vol.pointer_mut("/projected") {
                set_default(p, "defaultMode", json!(420));
            }
            if let Some(h) = vol.pointer_mut("/hostPath") {
                set_default(h, "type", json!(""));
            }
        }
    }
    if !v["status"].is_object() {
        v["status"] = json!({});
    }
    set_default(&mut v["status"], "phase", json!("Pending"));
}

use karavel_k8s_proto::k8s::io::api::core::v1 as core;

/// Fill an absent field. Go clients marshal every scalar, so a string
/// field a client never set arrives as `Some("")`, which counts as absent
/// here too (the apiserver sees the Go zero value either way).
fn or_default<T: Unset>(slot: &mut Option<T>, v: impl FnOnce() -> T) {
    if slot.as_ref().is_none_or(Unset::is_unset) {
        *slot = Some(v());
    }
}

trait Unset {
    fn is_unset(&self) -> bool {
        false
    }
}
impl Unset for String {
    fn is_unset(&self) -> bool {
        self.is_empty()
    }
}
impl Unset for bool {}
impl Unset for i32 {}
impl Unset for i64 {}
impl Unset for core::PodSecurityContext {}
impl Unset for core::ResourceRequirements {}

fn container_defaults_proto(c: &mut core::Container) {
    let image = c.image.as_deref().unwrap_or("");
    let latest = !image.contains(':') || image.ends_with(":latest");
    or_default(&mut c.image_pull_policy, || {
        if latest { "Always" } else { "IfNotPresent" }.to_string()
    });
    or_default(&mut c.termination_message_path, || {
        "/dev/termination-log".to_string()
    });
    or_default(&mut c.termination_message_policy, || "File".to_string());
    or_default(&mut c.resources, Default::default);
    for p in &mut c.ports {
        or_default(&mut p.protocol, || "TCP".to_string());
    }
    for e in &mut c.env {
        if let Some(f) = e.value_from.as_mut().and_then(|v| v.field_ref.as_mut()) {
            or_default(&mut f.api_version, || "v1".to_string());
        }
    }
}

/// The same defaults as [`pod`], on the generated type: what a protobuf
/// create from kubelet goes through without a JSON step.
pub fn pod_proto(p: &mut core::Pod) {
    let spec = p.spec.get_or_insert_with(Default::default);
    or_default(&mut spec.restart_policy, || "Always".to_string());
    or_default(&mut spec.dns_policy, || "ClusterFirst".to_string());
    or_default(&mut spec.enable_service_links, || true);
    or_default(&mut spec.termination_grace_period_seconds, || 30);
    or_default(&mut spec.scheduler_name, || "default-scheduler".to_string());
    or_default(&mut spec.security_context, Default::default);
    or_default(&mut spec.preemption_policy, || {
        "PreemptLowerPriority".to_string()
    });
    or_default(&mut spec.priority, || 0);
    for c in spec
        .containers
        .iter_mut()
        .chain(spec.init_containers.iter_mut())
    {
        container_defaults_proto(c);
    }
    for vol in &mut spec.volumes {
        if let Some(src) = vol.volume_source.as_mut() {
            if let Some(s) = src.secret.as_mut() {
                or_default(&mut s.default_mode, || 420);
            }
            if let Some(c) = src.config_map.as_mut() {
                or_default(&mut c.default_mode, || 420);
            }
            if let Some(pr) = src.projected.as_mut() {
                or_default(&mut pr.default_mode, || 420);
            }
            if let Some(h) = src.host_path.as_mut() {
                or_default(&mut h.r#type, String::new);
            }
        }
    }
    let status = p.status.get_or_insert_with(Default::default);
    or_default(&mut status.phase, || "Pending".to_string());
}

#[cfg(test)]
mod tests {
    use super::*;

    /// client-go marshals every scalar: a pod it never set a phase on
    /// arrives with `phase: ""`. The default must still apply (kwok's
    /// pod stage needs `Pending`) and the empty strings must not be
    /// served to JSON readers.
    #[test]
    fn go_zero_values_count_as_unset() {
        use prost::Message;
        let mut p = core::Pod {
            spec: Some(core::PodSpec {
                containers: vec![core::Container {
                    name: Some("c".into()),
                    image: Some("busybox".into()),
                    working_dir: Some(String::new()),
                    ..Default::default()
                }],
                restart_policy: Some(String::new()),
                ..Default::default()
            }),
            status: Some(core::PodStatus {
                phase: Some(String::new()),
                host_ip: Some(String::new()),
                ..Default::default()
            }),
            ..Default::default()
        };
        pod_proto(&mut p);
        let v = crate::proto::decode_object("v1", "Pod", &p.encode_to_vec()).unwrap();
        assert_eq!(v["status"]["phase"], "Pending");
        assert_eq!(v["spec"]["restartPolicy"], "Always");
        assert!(v["status"].get("hostIP").is_none(), "{v}");
        assert!(
            v["spec"]["containers"][0].get("workingDir").is_none(),
            "{v}"
        );
    }

    #[test]
    fn pod_defaults_proto_match_json() {
        use prost::Message;
        let mut p = core::Pod {
            spec: Some(core::PodSpec {
                node_name: Some("n".into()),
                containers: vec![
                    core::Container {
                        name: Some("c".into()),
                        image: Some("busybox".into()),
                        ..Default::default()
                    },
                    core::Container {
                        name: Some("d".into()),
                        image: Some("x:1.2".into()),
                        ports: vec![core::ContainerPort {
                            container_port: Some(80),
                            ..Default::default()
                        }],
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        pod_proto(&mut p);
        let v = crate::proto::decode_object("v1", "Pod", &p.encode_to_vec()).unwrap();
        let mut j = json!({"spec": {"nodeName": "n", "containers": [{"name": "c", "image": "busybox"}, {"name": "d", "image": "x:1.2", "ports": [{"containerPort": 80}]}]}});
        pod(&mut j);
        for path in [
            "/spec/restartPolicy",
            "/spec/dnsPolicy",
            "/spec/enableServiceLinks",
            "/spec/terminationGracePeriodSeconds",
            "/spec/schedulerName",
            "/spec/preemptionPolicy",
            "/spec/priority",
            "/spec/containers/0/imagePullPolicy",
            "/spec/containers/1/imagePullPolicy",
            "/spec/containers/1/ports/0/protocol",
            "/spec/containers/0/terminationMessagePath",
            "/status/phase",
        ] {
            assert_eq!(v.pointer(path), j.pointer(path), "{path}");
        }
    }

    #[test]
    fn pod_defaults() {
        let mut p = json!({"spec": {"nodeName": "n", "containers": [{"name": "c", "image": "busybox"}, {"name": "d", "image": "x:1.2", "ports": [{"containerPort": 80}]}]}});
        pod(&mut p);
        assert_eq!(p["spec"]["enableServiceLinks"], true);
        assert_eq!(p["spec"]["restartPolicy"], "Always");
        assert_eq!(p["spec"]["containers"][0]["imagePullPolicy"], "Always");
        assert_eq!(
            p["spec"]["containers"][1]["imagePullPolicy"],
            "IfNotPresent"
        );
        assert_eq!(p["spec"]["containers"][1]["ports"][0]["protocol"], "TCP");
        assert_eq!(p["status"]["phase"], "Pending");
    }
}
