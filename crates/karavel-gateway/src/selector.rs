//! Label and field selectors, the subset node agents send. kwok uses
//! `labelSelector=kwok-group=N`, `fieldSelector=metadata.name=X`,
//! `spec.nodeName=X` and `spec.nodeName!=`. kubelet uses `spec.nodeName=X`
//! on pods and `metadata.name=X` on nodes, ConfigMaps and Secrets.

use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LabelReq {
    Eq(String, String),
    Ne(String, String),
    In(String, Vec<String>),
    NotIn(String, Vec<String>),
    Exists(String),
    NotExists(String),
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LabelSelector(pub Vec<LabelReq>);

impl LabelSelector {
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut reqs = Vec::new();
        for term in split_top_level(s) {
            let term = term.trim();
            if term.is_empty() {
                continue;
            }
            if let Some(k) = term.strip_prefix('!') {
                reqs.push(LabelReq::NotExists(k.trim().to_string()));
                continue;
            }
            if let Some(open) = term.find('(') {
                let head = term[..open].trim();
                let close = term
                    .rfind(')')
                    .ok_or_else(|| format!("bad selector {term:?}"))?;
                let vals: Vec<String> = term[open + 1..close]
                    .split(',')
                    .map(|v| v.trim().to_string())
                    .filter(|v| !v.is_empty())
                    .collect();
                let (key, op) = head
                    .rsplit_once(char::is_whitespace)
                    .ok_or_else(|| format!("bad selector {term:?}"))?;
                let key = key.trim().to_string();
                match op.to_ascii_lowercase().as_str() {
                    "in" => reqs.push(LabelReq::In(key, vals)),
                    "notin" => reqs.push(LabelReq::NotIn(key, vals)),
                    _ => return Err(format!("bad selector operator in {term:?}")),
                }
                continue;
            }
            if let Some((k, v)) = term.split_once("!=") {
                reqs.push(LabelReq::Ne(k.trim().to_string(), v.trim().to_string()));
            } else if let Some((k, v)) = term.split_once("==") {
                reqs.push(LabelReq::Eq(k.trim().to_string(), v.trim().to_string()));
            } else if let Some((k, v)) = term.split_once('=') {
                reqs.push(LabelReq::Eq(k.trim().to_string(), v.trim().to_string()));
            } else {
                reqs.push(LabelReq::Exists(term.to_string()));
            }
        }
        Ok(LabelSelector(reqs))
    }

    pub fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.0.iter().all(|r| match r {
            LabelReq::Eq(k, v) => labels.get(k) == Some(v),
            LabelReq::Ne(k, v) => labels.get(k) != Some(v),
            LabelReq::In(k, vs) => labels.get(k).is_some_and(|x| vs.contains(x)),
            LabelReq::NotIn(k, vs) => !labels.get(k).is_some_and(|x| vs.contains(x)),
            LabelReq::Exists(k) => labels.contains_key(k),
            LabelReq::NotExists(k) => !labels.contains_key(k),
        })
    }
}

fn split_top_level(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0i32;
    let mut start = 0;
    for (i, c) in s.char_indices() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    out.push(&s[start..]);
    out
}

/// The fields a node agent selects on. Anything else is rejected as the
/// apiserver would ("field label not supported").
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Field {
    Name,
    Namespace,
    NodeName,
    /// `spec.clusterIP` on Services: kubelet lists `spec.clusterIP!=None`.
    ClusterIp,
    /// Any other field, by its path: read from the object itself, which
    /// has to be decoded for it. Which paths a kind has is the caller's
    /// to check ([`fields_of`]).
    Path(String),
}

/// The field selectors a kind has upstream beyond `metadata.name` and
/// `metadata.namespace`, which every kind has.
pub fn fields_of(kind: &str) -> &'static [&'static str] {
    match kind {
        "Pod" => &[
            "spec.nodeName",
            "spec.restartPolicy",
            "spec.schedulerName",
            "spec.serviceAccountName",
            "spec.hostNetwork",
            "status.phase",
            "status.podIP",
            "status.nominatedNodeName",
        ],
        "Node" => &["spec.unschedulable"],
        "Service" => &["spec.clusterIP", "spec.type"],
        "Namespace" => &["status.phase"],
        "Secret" => &["type"],
        "Event" => &[
            "involvedObject.kind",
            "involvedObject.namespace",
            "involvedObject.name",
            "involvedObject.uid",
            "involvedObject.apiVersion",
            "involvedObject.resourceVersion",
            "involvedObject.fieldPath",
            "reason",
            "reportingComponent",
            "source",
            "type",
        ],
        // Not upstream's, but what the node paths select them by.
        "ResourceSlice" => &["spec.nodeName"],
        _ => &[],
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldReq {
    pub field: Field,
    pub value: String,
    pub negate: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FieldSelector(pub Vec<FieldReq>);

impl FieldSelector {
    pub fn parse(s: &str) -> Result<Self, String> {
        let mut reqs = Vec::new();
        for term in s.split(',') {
            let term = term.trim();
            if term.is_empty() {
                continue;
            }
            let (path, value, negate) = if let Some((p, v)) = term.split_once("!=") {
                (p, v, true)
            } else if let Some((p, v)) = term.split_once("==") {
                (p, v, false)
            } else if let Some((p, v)) = term.split_once('=') {
                (p, v, false)
            } else {
                return Err(format!("bad field selector {term:?}"));
            };
            let field = match path.trim() {
                "metadata.name" => Field::Name,
                "metadata.namespace" => Field::Namespace,
                "spec.nodeName" => Field::NodeName,
                "spec.clusterIP" => Field::ClusterIp,
                other => Field::Path(other.to_string()),
            };
            reqs.push(FieldReq {
                field,
                value: value.trim().to_string(),
                negate,
            });
        }
        Ok(FieldSelector(reqs))
    }

    pub fn matches(&self, name: &str, namespace: &str, node_name: &str, cluster_ip: &str) -> bool {
        self.0.iter().all(|r| {
            let actual = match &r.field {
                Field::Name => name,
                Field::Namespace => namespace,
                Field::NodeName => node_name,
                Field::ClusterIp => cluster_ip,
                // Decided on the object: `matches_object`.
                Field::Path(_) => return true,
            };
            (actual == r.value) != r.negate
        })
    }

    /// The fields selected by path, if any: the object has to be decoded
    /// to check them.
    pub fn paths(&self) -> impl Iterator<Item = &str> {
        self.0.iter().filter_map(|r| match &r.field {
            Field::Path(p) => Some(p.as_str()),
            _ => None,
        })
    }

    /// The requirements on fields selected by path, against the object
    /// as JSON. A field that is not set compares as the empty string, as
    /// upstream's field sets have it.
    pub fn matches_object(&self, obj: &serde_json::Value) -> bool {
        self.0.iter().all(|r| {
            let Field::Path(path) = &r.field else {
                return true;
            };
            // An Event's `source` is its component.
            let path = if path == "source" {
                "source.component"
            } else {
                path
            };
            let mut v = obj;
            for part in path.split('.') {
                v = &v[part];
            }
            let actual = match v {
                serde_json::Value::String(s) => s.clone(),
                serde_json::Value::Null => String::new(),
                other => other.to_string(),
            };
            (actual == r.value) != r.negate
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels() {
        let s = LabelSelector::parse("kwok-group=3,type in (kwok, real),!gone,x!=y").unwrap();
        let mut l = BTreeMap::new();
        l.insert("kwok-group".to_string(), "3".to_string());
        l.insert("type".to_string(), "kwok".to_string());
        assert!(s.matches(&l));
        l.insert("gone".to_string(), "".to_string());
        assert!(!s.matches(&l));
    }

    #[test]
    fn fields() {
        let f = FieldSelector::parse("spec.nodeName!=").unwrap();
        assert!(f.matches("p", "default", "n1", ""));
        assert!(!f.matches("p", "default", "", ""));
        let f = FieldSelector::parse("metadata.name=kwok-node-1").unwrap();
        assert!(f.matches("kwok-node-1", "", "", ""));
        let f = FieldSelector::parse("status.phase=Running,spec.hostNetwork!=true").unwrap();
        assert_eq!(
            f.paths().collect::<Vec<_>>(),
            ["status.phase", "spec.hostNetwork"]
        );
        assert!(
            f.matches("p", "default", "", ""),
            "paths are not decided on the metadata"
        );
        assert!(f.matches_object(&serde_json::json!({"status": {"phase": "Running"}})));
        assert!(!f.matches_object(
            &serde_json::json!({"status": {"phase": "Running"}, "spec": {"hostNetwork": true}})
        ));
        assert!(!f.matches_object(&serde_json::json!({"spec": {}})));
    }
}
