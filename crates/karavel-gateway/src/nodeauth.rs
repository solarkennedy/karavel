//! The node authorizer for the south door: what a kubelet's certificate
//! identity (`system:node:<name>`, organization `system:nodes`) may do,
//! after upstream's `plugin/pkg/auth/authorizer/node` and the
//! `system:node` role, with the NodeRestriction admission plugin's name
//! checks folded in (the gateway has no admission chain). Paths the
//! gateway forwards to the apiserver are authorized there.
//!
//! A node may: read Nodes, Services, RuntimeClasses and CSIDrivers;
//! create and write its own Node and `nodes/status`, its own Lease in
//! `kube-node-lease`, its own CSINode; list and watch Pods only with
//! `spec.nodeName=<self>`, read and write the status of pods bound to it,
//! create mirror pods for itself and delete pods bound to it; create and
//! patch Events; read a ConfigMap, Secret or ServiceAccount only when a
//! pod bound to it references the object (a watch on one, as kubelet's
//! default change-detection strategy opens, counts as a read with the
//! `metadata.name` selector); write ResourceSlices and
//! PodCertificateRequests for itself. Everything else is forbidden.
//!
//! Only certificate identities are checked. The plain-HTTP identities
//! (bearer tokens, `Impersonate-User`) exist for the harnesses, which
//! stand in for whole fleets. kwok's identities (`kwok-<g>`, in
//! `system:nodes` but not node-shaped) manage many nodes and are not
//! restricted either, as upstream's kwok runs with a cluster role.

use crate::selector::Field;
use crate::store::{
    ApiError, Filter, Store, CONFIGMAP, CSIDRIVER, CSINODE, EVENT, KINDS, LEASE, NODE, POD,
    PODCERTIFICATEREQUEST, RESOURCESLICE, RUNTIMECLASS, SECRET, SERVICE, SERVICEACCOUNT,
};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verb {
    Get,
    List,
    Watch,
    Create,
    Update,
    Patch,
    Delete,
    DeleteCollection,
}

impl Verb {
    fn name(self) -> &'static str {
        match self {
            Verb::Get => "get",
            Verb::List => "list",
            Verb::Watch => "watch",
            Verb::Create => "create",
            Verb::Update => "update",
            Verb::Patch => "patch",
            Verb::Delete => "delete",
            Verb::DeleteCollection => "deletecollection",
        }
    }
    fn reads(self) -> bool {
        matches!(self, Verb::Get | Verb::List | Verb::Watch)
    }
    fn writes_existing(self) -> bool {
        matches!(self, Verb::Update | Verb::Patch | Verb::Delete)
    }
}

/// One request as the authorizer sees it.
pub struct Req<'a> {
    pub kind: usize,
    pub verb: Verb,
    /// `status` subresource.
    pub status: bool,
    pub ns: &'a str,
    /// The item's name; empty on a collection.
    pub name: &'a str,
    /// A collection's selectors.
    pub filter: Option<&'a Filter>,
    /// The decoded body of a create.
    pub body: Option<&'a Value>,
}

/// The node name of a kubelet-shaped certificate identity.
pub fn node_of(cn: &str, node_org: bool) -> Option<&str> {
    if !node_org {
        return None;
    }
    cn.strip_prefix("system:node:").filter(|n| !n.is_empty())
}

fn forbidden(node: &str, r: &Req, why: &str) -> ApiError {
    let kind = &KINDS[r.kind];
    let group = kind
        .api_version
        .split_once('/')
        .map(|(g, _)| g)
        .unwrap_or("");
    let res = if r.status {
        format!("{}/status", kind.plural)
    } else {
        kind.plural.to_string()
    };
    let scope = if kind.namespaced {
        format!("in the namespace \"{}\"", r.ns)
    } else {
        "at the cluster scope".to_string()
    };
    let subject = if r.name.is_empty() {
        kind.plural.to_string()
    } else {
        format!("{} \"{}\"", kind.plural, r.name)
    };
    ApiError {
        code: 403,
        reason: "Forbidden",
        message: format!(
            "{subject} is forbidden: User \"system:node:{node}\" cannot {} resource \"{res}\" in API group \"{group}\" {scope}: {why}",
            r.verb.name()
        ),
    }
}

/// Allow or forbid `r` for node `node`.
pub fn authorize(store: &Store, node: &str, r: &Req) -> Result<(), ApiError> {
    let own_name = r.name == node;
    let selector_is_self = |field: Field| {
        r.filter
            .and_then(|f| f.exact_field(field))
            .is_some_and(|v| v == node)
    };
    let ok = match r.kind {
        NODE => match r.verb {
            Verb::Get | Verb::List | Verb::Watch => true,
            Verb::Create => body_name(r.body) == Some(node),
            Verb::Update | Verb::Patch | Verb::Delete => own_name,
            Verb::DeleteCollection => false,
        },
        LEASE => {
            r.ns == "kube-node-lease"
                && match r.verb {
                    Verb::Get | Verb::Update | Verb::Patch | Verb::Delete => own_name,
                    Verb::Create => body_name(r.body) == Some(node),
                    _ => false,
                }
        }
        CSINODE => match r.verb {
            Verb::Get | Verb::Update | Verb::Patch | Verb::Delete => own_name,
            Verb::Create => body_name(r.body) == Some(node),
            _ => false,
        },
        POD => match r.verb {
            Verb::List | Verb::Watch => selector_is_self(Field::NodeName),
            Verb::Get => on_node(store, POD, r.ns, r.name, node),
            Verb::Update | Verb::Patch => r.status && on_node(store, POD, r.ns, r.name, node),
            Verb::Delete => on_node(store, POD, r.ns, r.name, node),
            Verb::Create => {
                // Mirror pods (static pods) for this node, nothing else.
                r.body.is_some_and(|b| {
                    b["metadata"]["annotations"]["kubernetes.io/config.mirror"].is_string()
                        && b["spec"]["nodeName"].as_str() == Some(node)
                })
            }
            Verb::DeleteCollection => false,
        },
        EVENT => matches!(r.verb, Verb::Create | Verb::Update | Verb::Patch),
        SERVICE | RUNTIMECLASS | CSIDRIVER => r.verb.reads(),
        CONFIGMAP | SECRET | SERVICEACCOUNT => match r.verb {
            Verb::Get => referenced_by_pod_on(store, r.kind, r.ns, r.name, node),
            Verb::List | Verb::Watch => r
                .filter
                .and_then(|f| f.exact_field(Field::Name))
                .is_some_and(|name| referenced_by_pod_on(store, r.kind, r.ns, name, node)),
            _ => false,
        },
        RESOURCESLICE => match r.verb {
            Verb::List | Verb::Watch | Verb::DeleteCollection => selector_is_self(Field::NodeName),
            Verb::Get | Verb::Update | Verb::Patch | Verb::Delete => {
                on_node(store, RESOURCESLICE, "", r.name, node)
            }
            Verb::Create => r
                .body
                .is_some_and(|b| b["spec"]["nodeName"].as_str() == Some(node)),
        },
        PODCERTIFICATEREQUEST => match r.verb {
            Verb::List | Verb::Watch => selector_is_self(Field::NodeName),
            Verb::Get => on_node(store, PODCERTIFICATEREQUEST, r.ns, r.name, node),
            Verb::Create => r
                .body
                .is_some_and(|b| b["spec"]["nodeName"].as_str() == Some(node)),
            _ => false,
        },
        _ => false,
    };
    if ok {
        return Ok(());
    }
    let why = match r.kind {
        POD if r.verb.reads() && r.name.is_empty() => {
            "can only list/watch pods with spec.nodeName field selector"
        }
        POD if r.verb.writes_existing() || r.verb == Verb::Get => {
            "can only access pods bound to the node"
        }
        POD => "can only create mirror pods bound to the node",
        CONFIGMAP | SECRET | SERVICEACCOUNT => "no relationship found between node and this object",
        NODE | LEASE | CSINODE | RESOURCESLICE | PODCERTIFICATEREQUEST => {
            "can only access objects for the node itself"
        }
        _ => "node authorizer",
    };
    Err(forbidden(node, r, why))
}

fn body_name(body: Option<&Value>) -> Option<&str> {
    body.and_then(|b| b["metadata"]["name"].as_str())
}

/// Whether the object exists and its `spec.nodeName` is `node`.
fn on_node(store: &Store, k: usize, ns: &str, name: &str, node: &str) -> bool {
    store
        .get(k, ns, name)
        .is_some_and(|o| o.meta.node_name == node)
}

/// Whether a pod bound to `node` references the ConfigMap, Secret or
/// ServiceAccount `ns/name`: volumes (plain and projected), env and
/// envFrom of every container, imagePullSecrets, serviceAccountName.
fn referenced_by_pod_on(store: &Store, k: usize, ns: &str, name: &str, node: &str) -> bool {
    let f = Filter {
        labels: None,
        fields: Some(crate::selector::FieldSelector(vec![
            crate::selector::FieldReq {
                field: Field::NodeName,
                value: node.to_string(),
                negate: false,
            },
        ])),
    };
    let (_, pods) = store.list(POD, Some(ns), &f);
    pods.iter().any(|p| {
        let Ok(v) = serde_json::from_slice::<Value>(&p.json()) else {
            return false;
        };
        pod_references(&v, k, name)
    })
}

fn pod_references(pod: &Value, k: usize, name: &str) -> bool {
    let spec = &pod["spec"];
    let is = |v: &Value| v.as_str() == Some(name);
    if k == SERVICEACCOUNT {
        return is(&spec["serviceAccountName"])
            || is(&spec["serviceAccount"])
            || (name == "default" && spec["serviceAccountName"].is_null());
    }
    let (vol_key, vol_name, env_ref, env_from) = if k == CONFIGMAP {
        ("configMap", "name", "configMapKeyRef", "configMapRef")
    } else {
        ("secret", "secretName", "secretKeyRef", "secretRef")
    };
    let arr = |v: &Value| v.as_array().cloned().unwrap_or_default();
    for vol in arr(&spec["volumes"]) {
        if is(&vol[vol_key][vol_name]) {
            return true;
        }
        for src in arr(&vol["projected"]["sources"]) {
            if is(&src[vol_key]["name"]) {
                return true;
            }
        }
    }
    if k == SECRET
        && arr(&spec["imagePullSecrets"])
            .iter()
            .any(|s| is(&s["name"]))
    {
        return true;
    }
    for list in ["containers", "initContainers", "ephemeralContainers"] {
        for c in arr(&spec[list]) {
            if arr(&c["env"])
                .iter()
                .any(|e| is(&e["valueFrom"][env_ref]["name"]))
                || arr(&c["envFrom"]).iter().any(|e| is(&e[env_from]["name"]))
            {
                return true;
            }
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::selector::FieldSelector;
    use serde_json::json;

    fn req<'a>(kind: usize, verb: Verb, ns: &'a str, name: &'a str) -> Req<'a> {
        Req {
            kind,
            verb,
            status: false,
            ns,
            name,
            filter: None,
            body: None,
        }
    }

    #[test]
    fn identities() {
        assert_eq!(node_of("system:node:n1", true), Some("n1"));
        assert_eq!(node_of("system:node:n1", false), None);
        assert_eq!(node_of("kwok-0", true), None);
        assert_eq!(node_of("admin", false), None);
    }

    #[test]
    fn nodes_leases_and_pods() {
        let s = Store::new();
        s.create(NODE, "", json!({"metadata": {"name": "n1"}}))
            .unwrap();
        s.create(NODE, "", json!({"metadata": {"name": "n2"}}))
            .unwrap();
        for (p, n) in [("p1", "n1"), ("p2", "n2")] {
            s.create(
                POD,
                "default",
                json!({"metadata": {"name": p, "namespace": "default"},
                       "spec": {"nodeName": n, "containers": [{"name": "c", "image": "x",
                           "envFrom": [{"configMapRef": {"name": format!("cm-{p}")}}]}],
                           "volumes": [{"name": "s", "secret": {"secretName": format!("sec-{p}")}},
                                       {"name": "t", "projected": {"sources": [{"configMap": {"name": "kube-root-ca.crt"}}]}}]}}),
            )
            .unwrap();
        }
        let ok = |r: &Req| authorize(&s, "n1", r).is_ok();
        assert!(ok(&req(NODE, Verb::Get, "", "n2")));
        assert!(ok(&req(NODE, Verb::Patch, "", "n1")));
        assert!(!ok(&req(NODE, Verb::Patch, "", "n2")));
        assert!(ok(&req(LEASE, Verb::Update, "kube-node-lease", "n1")));
        assert!(!ok(&req(LEASE, Verb::Update, "kube-node-lease", "n2")));
        assert!(!ok(&req(LEASE, Verb::Update, "default", "n1")));
        let body = json!({"metadata": {"name": "n1"}});
        let mut c = req(LEASE, Verb::Create, "kube-node-lease", "");
        c.body = Some(&body);
        assert!(ok(&c));
        // Pods: own node's only, lists with the selector only.
        assert!(ok(&req(POD, Verb::Get, "default", "p1")));
        assert!(!ok(&req(POD, Verb::Get, "default", "p2")));
        let mut st = req(POD, Verb::Patch, "default", "p1");
        assert!(!ok(&st), "pod spec writes are not a node's");
        st.status = true;
        assert!(ok(&st));
        assert!(ok(&req(POD, Verb::Delete, "default", "p1")));
        let mine = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("spec.nodeName=n1").unwrap()),
        };
        let mut l = req(POD, Verb::Watch, "", "");
        assert!(!ok(&l));
        l.filter = Some(&mine);
        assert!(ok(&l));
        let mirror = json!({"metadata": {"name": "static-n1", "annotations": {"kubernetes.io/config.mirror": "abc"}},
                            "spec": {"nodeName": "n1"}});
        let mut cr = req(POD, Verb::Create, "default", "");
        assert!(!ok(&cr));
        cr.body = Some(&mirror);
        assert!(ok(&cr));
        // Config: only what a pod on the node references.
        assert!(ok(&req(CONFIGMAP, Verb::Get, "default", "cm-p1")));
        assert!(!ok(&req(CONFIGMAP, Verb::Get, "default", "cm-p2")));
        assert!(ok(&req(
            CONFIGMAP,
            Verb::Get,
            "default",
            "kube-root-ca.crt"
        )));
        assert!(ok(&req(SECRET, Verb::Get, "default", "sec-p1")));
        assert!(!ok(&req(SECRET, Verb::Get, "default", "sec-p2")));
        assert!(ok(&req(SERVICEACCOUNT, Verb::Get, "default", "default")));
        let by_name = Filter {
            labels: None,
            fields: Some(FieldSelector::parse("metadata.name=sec-p1").unwrap()),
        };
        let mut w = req(SECRET, Verb::Watch, "default", "");
        assert!(!ok(&w), "a bare secret watch");
        w.filter = Some(&by_name);
        assert!(ok(&w));
        assert!(ok(&req(EVENT, Verb::Create, "default", "")));
        assert!(!ok(&req(EVENT, Verb::List, "default", "")));
        assert!(ok(&req(SERVICE, Verb::List, "", "")));
        let e = authorize(&s, "n1", &req(POD, Verb::Get, "default", "p2")).unwrap_err();
        assert_eq!(e.code, 403);
        assert!(
            e.message
                .contains("User \"system:node:n1\" cannot get resource \"pods\""),
            "{}",
            e.message
        );
    }
}
