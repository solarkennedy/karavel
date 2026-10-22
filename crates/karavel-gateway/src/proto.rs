//! Kubernetes protobuf request bodies, which is what kubelet sends: the
//! `runtime.Unknown` envelope behind the `k8s\0` magic, carrying a core or
//! coordination object. Decoded dynamically from the vendored descriptors
//! into the same JSON the store keeps, following the Kubernetes JSON
//! conventions rather than proto3 JSON: `Quantity`, `Time`, `MicroTime` and
//! `IntOrString` become strings or numbers, `RawExtension`/`FieldsV1` embed
//! their JSON, int64 stays a number, bytes are base64.

use base64::Engine;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MessageDescriptor, ReflectMessage, Value as PV,
};
use serde_json::{Map, Value};
use std::sync::OnceLock;

pub const CONTENT_TYPE: &str = "application/vnd.kubernetes.protobuf";
const MAGIC: &[u8] = &[0x6b, 0x38, 0x73, 0x00];

fn pool() -> &'static DescriptorPool {
    static POOL: OnceLock<DescriptorPool> = OnceLock::new();
    POOL.get_or_init(|| {
        DescriptorPool::decode(karavel_k8s_proto::DESCRIPTORS).expect("vendored descriptors")
    })
}

fn message_for(api_version: &str, kind: &str) -> Option<MessageDescriptor> {
    let (group, version) = match api_version.split_once('/') {
        Some((g, v)) => (g, v),
        None => ("core", api_version),
    };
    // Options and list types live in apimachinery's meta/v1, not core.
    if matches!(
        kind,
        "DeleteOptions"
            | "CreateOptions"
            | "UpdateOptions"
            | "PatchOptions"
            | "GetOptions"
            | "ListOptions"
            | "Status"
    ) {
        return pool().get_message_by_name(&format!("k8s.io.apimachinery.pkg.apis.meta.v1.{kind}"));
    }
    let pkg = match group {
        "core" | "" => "k8s.io.api.core".to_string(),
        g => format!(
            "k8s.io.api.{}",
            g.trim_end_matches(".k8s.io").replace('.', "_")
        ),
    };
    pool().get_message_by_name(&format!("{pkg}.{version}.{kind}"))
}

/// Decode a protobuf request body into the object's JSON.
pub fn decode(body: &[u8]) -> Result<Value, String> {
    let raw = body
        .strip_prefix(MAGIC)
        .ok_or_else(|| "missing k8s protobuf magic".to_string())?;
    let unknown = pool()
        .get_message_by_name("k8s.io.apimachinery.pkg.runtime.Unknown")
        .ok_or("no Unknown descriptor")?;
    let env = DynamicMessage::decode(unknown, raw).map_err(|e| format!("envelope: {e}"))?;
    let tm = env.get_field_by_name("typeMeta").ok_or("no typeMeta")?;
    let tm = tm.as_message().ok_or("typeMeta not a message")?;
    let api_version = tm
        .get_field_by_name("apiVersion")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    let kind = tm
        .get_field_by_name("kind")
        .and_then(|v| v.as_str().map(str::to_string))
        .unwrap_or_default();
    let inner = env
        .get_field_by_name("raw")
        .and_then(|v| v.as_bytes().cloned())
        .unwrap_or_default();
    let desc = message_for(&api_version, &kind)
        .ok_or_else(|| format!("no descriptor for {api_version} {kind}"))?;
    let msg = DynamicMessage::decode(desc, &inner[..]).map_err(|e| format!("{kind}: {e}"))?;
    let mut v = to_json(&msg);
    v["apiVersion"] = Value::String(api_version);
    v["kind"] = Value::String(kind);
    Ok(v)
}

fn to_json(msg: &DynamicMessage) -> Value {
    match special(msg) {
        Some(v) => v,
        None => {
            let mut out = Map::new();
            for (fd, val) in msg.fields() {
                let name = fd.json_name().to_string();
                if let Some(j) = value_to_json(&fd.kind(), val) {
                    out.insert(name, j);
                }
            }
            Value::Object(out)
        }
    }
}

fn value_to_json(kind: &Kind, v: &PV) -> Option<Value> {
    Some(match v {
        PV::Bool(b) => Value::Bool(*b),
        PV::I32(n) => Value::from(*n),
        PV::I64(n) => Value::from(*n),
        PV::U32(n) => Value::from(*n),
        PV::U64(n) => Value::from(*n),
        PV::F32(f) => Value::from(*f),
        PV::F64(f) => Value::from(*f),
        PV::String(s) => Value::String(s.clone()),
        PV::Bytes(b) => Value::String(base64::engine::general_purpose::STANDARD.encode(b)),
        PV::EnumNumber(n) => Value::from(*n),
        PV::Message(m) => to_json(m),
        PV::List(items) => {
            if items.is_empty() {
                return None;
            }
            Value::Array(
                items
                    .iter()
                    .filter_map(|i| value_to_json(kind, i))
                    .collect(),
            )
        }
        PV::Map(entries) => {
            if entries.is_empty() {
                return None;
            }
            let Kind::Message(entry) = kind else {
                return None;
            };
            let vfd = entry.get_field_by_name("value")?;
            let mut m = Map::new();
            for (k, val) in entries {
                let key = match k {
                    prost_reflect::MapKey::String(s) => s.clone(),
                    other => format!("{other:?}"),
                };
                if let Some(j) = value_to_json(&vfd.kind(), val) {
                    m.insert(key, j);
                }
            }
            Value::Object(m)
        }
    })
}

/// Kubernetes types whose JSON form is not their proto structure.
fn special(msg: &DynamicMessage) -> Option<Value> {
    let name = msg.descriptor().full_name().to_string();
    let get_i64 = |f: &str| msg.get_field_by_name(f).and_then(|v| v.as_i64());
    let get_i32 = |f: &str| msg.get_field_by_name(f).and_then(|v| v.as_i32());
    let get_str = |f: &str| {
        msg.get_field_by_name(f)
            .and_then(|v| v.as_str().map(str::to_string))
    };
    let get_bytes = |f: &str| msg.get_field_by_name(f).and_then(|v| v.as_bytes().cloned());
    match name.as_str() {
        "k8s.io.apimachinery.pkg.api.resource.Quantity" => {
            Some(Value::String(get_str("string").unwrap_or_default()))
        }
        "k8s.io.apimachinery.pkg.apis.meta.v1.Time" => Some(Value::String(rfc3339(
            get_i64("seconds").unwrap_or(0),
            get_i32("nanos").unwrap_or(0),
            0,
        ))),
        "k8s.io.apimachinery.pkg.apis.meta.v1.MicroTime" => Some(Value::String(rfc3339(
            get_i64("seconds").unwrap_or(0),
            get_i32("nanos").unwrap_or(0),
            6,
        ))),
        "k8s.io.apimachinery.pkg.util.intstr.IntOrString" => {
            if get_i64("type").unwrap_or(0) == 1 {
                Some(Value::String(get_str("strVal").unwrap_or_default()))
            } else {
                Some(Value::from(get_i32("intVal").unwrap_or(0)))
            }
        }
        "k8s.io.apimachinery.pkg.runtime.RawExtension"
        | "k8s.io.apimachinery.pkg.apis.meta.v1.FieldsV1" => {
            let raw = get_bytes("raw")
                .or_else(|| get_bytes("Raw"))
                .unwrap_or_default();
            Some(serde_json::from_slice(&raw).unwrap_or(Value::Null))
        }
        _ => None,
    }
}

/// RFC 3339 UTC with `frac` fractional digits (0 or 6, as Kubernetes
/// serializes Time and MicroTime).
pub fn rfc3339(secs: i64, nanos: i32, frac: usize) -> String {
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    let base = format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
        y,
        m,
        d,
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60
    );
    if frac == 6 {
        format!("{base}.{:06}Z", nanos / 1000)
    } else {
        format!("{base}Z")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use karavel_k8s_proto::k8s::io::api::core::v1 as core;
    use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
    use prost::Message;

    #[test]
    fn node_round_trip() {
        let node = core::Node {
            metadata: Some(meta::ObjectMeta {
                name: Some("n1".into()),
                labels: [("a".to_string(), "b".to_string())].into_iter().collect(),
                creation_timestamp: Some(meta::Time {
                    seconds: Some(1_700_000_000),
                    nanos: Some(0),
                }),
                ..Default::default()
            }),
            status: Some(core::NodeStatus {
                capacity: [(
                    "cpu".to_string(),
                    karavel_k8s_proto::k8s::io::apimachinery::pkg::api::resource::Quantity {
                        string: Some("4".into()),
                    },
                )]
                .into_iter()
                .collect(),
                conditions: vec![core::NodeCondition {
                    r#type: Some("Ready".into()),
                    status: Some("True".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let unknown = karavel_k8s_proto::k8s::io::apimachinery::pkg::runtime::Unknown {
            type_meta: Some(
                karavel_k8s_proto::k8s::io::apimachinery::pkg::runtime::TypeMeta {
                    api_version: Some("v1".into()),
                    kind: Some("Node".into()),
                },
            ),
            raw: Some(node.encode_to_vec().into()),
            content_encoding: None,
            content_type: None,
        };
        let mut body = MAGIC.to_vec();
        body.extend(unknown.encode_to_vec());
        let v = decode(&body).unwrap();
        assert_eq!(v["kind"], "Node");
        assert_eq!(v["apiVersion"], "v1");
        assert_eq!(v["metadata"]["name"], "n1");
        assert_eq!(v["metadata"]["labels"]["a"], "b");
        assert_eq!(v["metadata"]["creationTimestamp"], "2023-11-14T22:13:20Z");
        assert_eq!(v["status"]["capacity"]["cpu"], "4");
        assert_eq!(v["status"]["conditions"][0]["type"], "Ready");
        assert!(v["spec"].is_null());
    }
}
