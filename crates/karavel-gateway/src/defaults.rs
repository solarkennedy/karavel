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

#[cfg(test)]
mod tests {
    use super::*;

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
