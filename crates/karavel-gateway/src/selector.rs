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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Field {
    Name,
    Namespace,
    NodeName,
    /// `spec.clusterIP` on Services: kubelet lists `spec.clusterIP!=None`.
    ClusterIp,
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
                other => return Err(format!("field label not supported: {other}")),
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
            let actual = match r.field {
                Field::Name => name,
                Field::Namespace => namespace,
                Field::NodeName => node_name,
                Field::ClusterIp => cluster_ip,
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
        assert!(FieldSelector::parse("status.phase=Running").is_err());
    }
}
