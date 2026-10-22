//! Strategic merge patch (`application/strategic-merge-patch+json`), the
//! format kubelet uses for `nodes/status` and `pods/status`. Semantics follow
//! `k8s.io/apimachinery/pkg/util/strategicpatch`: objects merge recursively,
//! `null` deletes, lists with a merge key merge element-wise on that key,
//! lists with strategy `merge` but no key union primitives, and other lists
//! are replaced. Directives handled: `$patch: replace|delete`,
//! `$setElementOrder/<field>`, `$deleteFromPrimitiveList/<field>`,
//! `$retainKeys`.
//!
//! Merge keys come from the `+patchMergeKey`/`+patchStrategy` markers in the
//! upstream protos, resolved by path from the root kind; the table covers
//! what node agents patch (Pod and Node status, ObjectMeta).

use serde_json::{Map, Value};

#[derive(Clone, Copy)]
pub enum Strategy {
    /// Merge on this key.
    Key(&'static str),
    /// Primitive list union.
    Primitive,
}

/// (kind, dotted path with `[]` for list elements, strategy).
const TABLE: &[(&str, &str, Strategy)] = &[
    ("*", "metadata.ownerReferences", Strategy::Key("uid")),
    ("*", "metadata.finalizers", Strategy::Primitive),
    ("Node", "status.conditions", Strategy::Key("type")),
    ("Node", "status.addresses", Strategy::Key("type")),
    ("Node", "spec.podCIDRs", Strategy::Primitive),
    ("Pod", "status.conditions", Strategy::Key("type")),
    ("Pod", "status.hostIPs", Strategy::Key("ip")),
    ("Pod", "status.podIPs", Strategy::Key("ip")),
    ("Pod", "status.resourceClaimStatuses", Strategy::Key("name")),
    (
        "Pod",
        "status.containerStatuses[].volumeMounts",
        Strategy::Key("mountPath"),
    ),
    (
        "Pod",
        "status.containerStatuses[].allocatedResourcesStatus",
        Strategy::Key("name"),
    ),
    (
        "Pod",
        "status.initContainerStatuses[].volumeMounts",
        Strategy::Key("mountPath"),
    ),
    (
        "Pod",
        "status.initContainerStatuses[].allocatedResourcesStatus",
        Strategy::Key("name"),
    ),
    (
        "Pod",
        "status.ephemeralContainerStatuses[].volumeMounts",
        Strategy::Key("mountPath"),
    ),
    (
        "Pod",
        "status.ephemeralContainerStatuses[].allocatedResourcesStatus",
        Strategy::Key("name"),
    ),
    ("Pod", "spec.volumes", Strategy::Key("name")),
    ("Pod", "spec.initContainers", Strategy::Key("name")),
    ("Pod", "spec.containers", Strategy::Key("name")),
    ("Pod", "spec.ephemeralContainers", Strategy::Key("name")),
    ("Pod", "spec.imagePullSecrets", Strategy::Key("name")),
    ("Pod", "spec.hostAliases", Strategy::Key("ip")),
    (
        "Pod",
        "spec.topologySpreadConstraints",
        Strategy::Key("topologyKey"),
    ),
    ("Pod", "spec.schedulingGates", Strategy::Key("name")),
    ("Pod", "spec.resourceClaims", Strategy::Key("name")),
    (
        "Pod",
        "spec.containers[].ports",
        Strategy::Key("containerPort"),
    ),
    ("Pod", "spec.containers[].env", Strategy::Key("name")),
    (
        "Pod",
        "spec.containers[].volumeMounts",
        Strategy::Key("mountPath"),
    ),
    (
        "Pod",
        "spec.containers[].volumeDevices",
        Strategy::Key("devicePath"),
    ),
    (
        "Pod",
        "spec.initContainers[].ports",
        Strategy::Key("containerPort"),
    ),
    ("Pod", "spec.initContainers[].env", Strategy::Key("name")),
    (
        "Pod",
        "spec.initContainers[].volumeMounts",
        Strategy::Key("mountPath"),
    ),
    (
        "Pod",
        "spec.initContainers[].volumeDevices",
        Strategy::Key("devicePath"),
    ),
    ("Service", "spec.ports", Strategy::Key("port")),
    ("Service", "status.conditions", Strategy::Key("type")),
    ("ServiceAccount", "secrets", Strategy::Key("name")),
];

fn strategy(kind: &str, path: &str) -> Option<Strategy> {
    TABLE
        .iter()
        .find(|(k, p, _)| (*k == "*" || *k == kind) && *p == path)
        .map(|(_, _, s)| *s)
}

/// Apply `patch` to `original` in place.
pub fn apply(kind: &str, original: &mut Value, patch: &Value) -> Result<(), String> {
    merge_value(kind, "", original, patch)
}

fn join(path: &str, field: &str) -> String {
    if path.is_empty() {
        field.to_string()
    } else {
        format!("{path}.{field}")
    }
}

fn merge_value(kind: &str, path: &str, orig: &mut Value, patch: &Value) -> Result<(), String> {
    match patch {
        Value::Object(pm) => {
            if let Some(d) = pm.get("$patch") {
                match d.as_str() {
                    Some("replace") => {
                        let mut v = patch.clone();
                        v.as_object_mut().unwrap().remove("$patch");
                        *orig = v;
                        return Ok(());
                    }
                    Some("delete") => {
                        *orig = Value::Null;
                        return Ok(());
                    }
                    _ => return Err(format!("unknown $patch directive {d}")),
                }
            }
            if !orig.is_object() {
                *orig = Value::Object(Map::new());
            }
            let om = orig.as_object_mut().unwrap();
            if let Some(Value::Array(keys)) = pm.get("$retainKeys") {
                let keep: Vec<&str> = keys.iter().filter_map(Value::as_str).collect();
                om.retain(|k, _| keep.contains(&k.as_str()));
            }
            // Directives are applied after the fields they refer to.
            for (k, pv) in pm {
                if k.starts_with('$') {
                    continue;
                }
                let child = join(path, k);
                if pv.is_null() {
                    om.remove(k);
                    continue;
                }
                match pv {
                    Value::Array(pl) => {
                        let cur = om.remove(k).unwrap_or(Value::Null);
                        let merged = merge_list(kind, &child, cur, pl)?;
                        om.insert(k.clone(), merged);
                    }
                    Value::Object(_) => {
                        let mut cur = om.remove(k).unwrap_or(Value::Null);
                        merge_value(kind, &child, &mut cur, pv)?;
                        if !cur.is_null() {
                            om.insert(k.clone(), cur);
                        }
                    }
                    _ => {
                        om.insert(k.clone(), pv.clone());
                    }
                }
            }
            for (k, pv) in pm {
                if let Some(field) = k.strip_prefix("$setElementOrder/") {
                    if let (Some(Value::Array(order)), Some(Value::Array(cur))) =
                        (Some(pv), om.get_mut(field))
                    {
                        let child = join(path, field);
                        reorder(kind, &child, cur, order);
                    }
                } else if let Some(field) = k.strip_prefix("$deleteFromPrimitiveList/") {
                    if let (Value::Array(del), Some(Value::Array(cur))) = (pv, om.get_mut(field)) {
                        cur.retain(|x| !del.contains(x));
                    }
                }
            }
            Ok(())
        }
        Value::Array(pl) => {
            let cur = std::mem::take(orig);
            *orig = merge_list(kind, path, cur, pl)?;
            Ok(())
        }
        _ => {
            *orig = patch.clone();
            Ok(())
        }
    }
}

fn merge_list(kind: &str, path: &str, cur: Value, pl: &[Value]) -> Result<Value, String> {
    let Some(strat) = strategy(kind, path) else {
        return Ok(Value::Array(pl.to_vec()));
    };
    let mut list = match cur {
        Value::Array(a) => a,
        _ => Vec::new(),
    };
    match strat {
        Strategy::Primitive => {
            for v in pl {
                if !list.contains(v) {
                    list.push(v.clone());
                }
            }
        }
        Strategy::Key(key) => {
            let elem_path = format!("{path}[]");
            for pv in pl {
                let Some(pm) = pv.as_object() else {
                    return Err(format!("non-object element in keyed list {path}"));
                };
                let Some(kv) = pm.get(key) else {
                    return Err(format!("element in {path} lacks merge key {key}"));
                };
                let pos = list.iter().position(|e| e.get(key) == Some(kv));
                let delete = pm.get("$patch").and_then(Value::as_str) == Some("delete");
                match (pos, delete) {
                    (Some(i), true) => {
                        list.remove(i);
                    }
                    (None, true) => {}
                    (Some(i), false) => merge_value(kind, &elem_path, &mut list[i], pv)?,
                    (None, false) => {
                        let mut v = Value::Null;
                        merge_value(kind, &elem_path, &mut v, pv)?;
                        list.push(v);
                    }
                }
            }
        }
    }
    Ok(Value::Array(list))
}

fn reorder(kind: &str, path: &str, list: &mut Vec<Value>, order: &[Value]) {
    let rank = |e: &Value| -> usize {
        match strategy(kind, path) {
            Some(Strategy::Key(key)) => order
                .iter()
                .position(|o| o.get(key) == e.get(key))
                .unwrap_or(usize::MAX),
            _ => order.iter().position(|o| o == e).unwrap_or(usize::MAX),
        }
    };
    // Elements named in the order come first in that order; others keep
    // their relative order after them, as upstream does.
    let mut indexed: Vec<(usize, usize, Value)> = list
        .drain(..)
        .enumerate()
        .map(|(i, e)| (rank(&e), i, e))
        .collect();
    indexed.sort_by_key(|(r, i, _)| (*r, *i));
    list.extend(indexed.into_iter().map(|(_, _, e)| e));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn node_status_conditions_merge_by_type() {
        let mut node = json!({"status": {"conditions": [
            {"type": "Ready", "status": "False", "reason": "x"},
            {"type": "MemoryPressure", "status": "False"}
        ], "addresses": [{"type": "InternalIP", "address": "10.0.0.1"}], "images": [{"names": ["a"]}]}});
        // What kubelet's CreateTwoWayMergePatch produces for a Ready flip.
        let patch = json!({"status": {
            "$setElementOrder/conditions": [{"type": "MemoryPressure"}, {"type": "Ready"}],
            "conditions": [{"type": "Ready", "status": "True", "reason": "KubeletReady"}],
            "images": [{"names": ["b"]}]
        }});
        apply("Node", &mut node, &patch).unwrap();
        let conds = node["status"]["conditions"].as_array().unwrap();
        assert_eq!(conds.len(), 2);
        assert_eq!(conds[0]["type"], "MemoryPressure");
        assert_eq!(conds[1]["type"], "Ready");
        assert_eq!(conds[1]["status"], "True");
        assert_eq!(conds[1]["reason"], "KubeletReady");
        assert_eq!(node["status"]["images"], json!([{"names": ["b"]}]));
        assert_eq!(node["status"]["addresses"].as_array().unwrap().len(), 1);
    }

    #[test]
    fn delete_directives_and_primitives() {
        let mut pod = json!({"metadata": {"finalizers": ["a", "b"]}, "status": {
            "conditions": [{"type": "Ready", "status": "True"}, {"type": "Init", "status": "True"}],
            "podIP": "1.2.3.4"}});
        let patch = json!({"metadata": {"finalizers": ["c"], "$deleteFromPrimitiveList/finalizers": ["a"]},
            "status": {"conditions": [{"type": "Init", "$patch": "delete"}], "podIP": null,
                       "containerStatuses": [{"name": "c1", "ready": true}]}});
        apply("Pod", &mut pod, &patch).unwrap();
        assert_eq!(pod["metadata"]["finalizers"], json!(["b", "c"]));
        assert_eq!(
            pod["status"]["conditions"],
            json!([{"type": "Ready", "status": "True"}])
        );
        assert!(pod["status"].get("podIP").is_none());
        assert_eq!(pod["status"]["containerStatuses"][0]["name"], "c1");
        let mut n = json!({"spec": {"a": 1, "b": 2}});
        apply(
            "Node",
            &mut n,
            &json!({"spec": {"$patch": "replace", "c": 3}}),
        )
        .unwrap();
        assert_eq!(n, json!({"spec": {"c": 3}}));
    }
}
