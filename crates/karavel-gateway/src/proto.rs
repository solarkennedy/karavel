//! Kubernetes protobuf request bodies, which is what kubelet sends: the
//! `runtime.Unknown` envelope behind the `k8s\0` magic, carrying a core or
//! coordination object, and the conversion between the arena's protobuf and
//! the JSON its readers get. The store's kinds convert through static
//! tables (`k8s_static`), which render what the apiserver renders; anything
//! else (options, `Status`, lists) is decoded dynamically from the vendored
//! descriptors, following the Kubernetes JSON conventions rather than
//! proto3 JSON: `Quantity`, `Time`, `MicroTime` and `IntOrString` become
//! strings or numbers, `RawExtension`/`FieldsV1` embed their JSON, int64
//! stays a number, bytes are base64.

use base64::Engine;
use prost_reflect::prost::Message as _;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MessageDescriptor, ReflectMessage, Value as PV,
};
use serde_json::{Map, Value};

pub const CONTENT_TYPE: &str = "application/vnd.kubernetes.protobuf";
/// What a protobuf watch stream is served as (`watch.go`): length-delimited
/// `WatchEvent`s, each embedding the object with the full envelope.
pub const STREAM_CONTENT_TYPE: &str = "application/vnd.kubernetes.protobuf;stream=watch";
pub const MAGIC: &[u8] = &[0x6b, 0x38, 0x73, 0x00];

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// A length-delimited field: key, length, payload.
fn put_bytes_field(out: &mut Vec<u8>, field: u32, payload: &[u8]) {
    put_varint(out, ((field as u64) << 3) | 2);
    put_varint(out, payload.len() as u64);
    out.extend_from_slice(payload);
}

/// The stored message with `metadata.resourceVersion` set: protobuf merges
/// repeated occurrences of an embedded message field, so appending an
/// `ObjectMeta { resourceVersion }` sets the field without decoding
/// anything. This is how the arena's bytes become a response.
pub fn with_rv(stored: &[u8], rv: u64) -> Vec<u8> {
    let rv = rv.to_string();
    let mut meta = Vec::with_capacity(rv.len() + 2);
    put_bytes_field(&mut meta, 6, rv.as_bytes());
    let mut out = Vec::with_capacity(stored.len() + meta.len() + 4);
    out.extend_from_slice(stored);
    put_bytes_field(&mut out, 1, &meta);
    out
}

/// The wire form of an object: magic, then `runtime.Unknown { typeMeta,
/// raw }`, which is what client-go's protobuf serializer reads.
pub fn envelope(api_version: &str, kind: &str, raw: &[u8]) -> Vec<u8> {
    let mut tm = Vec::with_capacity(api_version.len() + kind.len() + 4);
    put_bytes_field(&mut tm, 1, api_version.as_bytes());
    put_bytes_field(&mut tm, 2, kind.as_bytes());
    let mut out = Vec::with_capacity(raw.len() + tm.len() + MAGIC.len() + 8);
    out.extend_from_slice(MAGIC);
    put_bytes_field(&mut out, 1, &tm);
    put_bytes_field(&mut out, 2, raw);
    out
}

/// A `<Kind>List` message: `ListMeta { resourceVersion }` at 1, items at 2.
pub fn list_message(rv: u64, items: impl Iterator<Item = Vec<u8>>) -> Vec<u8> {
    let rv = rv.to_string();
    let mut lm = Vec::new();
    put_bytes_field(&mut lm, 2, rv.as_bytes());
    let mut out = Vec::new();
    put_bytes_field(&mut out, 1, &lm);
    for it in items {
        put_bytes_field(&mut out, 2, &it);
    }
    out
}

/// One frame of a protobuf watch stream: 4-byte big-endian length, then
/// `WatchEvent { type, object: RawExtension { raw: <envelope> } }`.
pub fn watch_frame(ty: &str, enveloped: &[u8]) -> Vec<u8> {
    let mut ext = Vec::with_capacity(enveloped.len() + 8);
    put_bytes_field(&mut ext, 1, enveloped);
    let mut ev = Vec::with_capacity(ext.len() + ty.len() + 8);
    put_bytes_field(&mut ev, 1, ty.as_bytes());
    put_bytes_field(&mut ev, 2, &ext);
    let mut out = Vec::with_capacity(ev.len() + 4);
    out.extend_from_slice(&(ev.len() as u32).to_be_bytes());
    out.extend_from_slice(&ev);
    out
}

/// Split a request body into (apiVersion, kind, raw message).
pub fn open_envelope(body: &[u8]) -> Result<(String, String, Vec<u8>), String> {
    let raw = body
        .strip_prefix(MAGIC)
        .ok_or_else(|| "missing k8s protobuf magic".to_string())?;
    let unknown = with_pool(|p| p.get_message_by_name("k8s.io.apimachinery.pkg.runtime.Unknown"))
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
    Ok((api_version, kind, inner.to_vec()))
}

/// The descriptor pool, one copy per thread. Every descriptor handle
/// prost-reflect hands out (`get_message_by_name`, `get_field_by_name`,
/// `kind`) clones the pool's `Arc`, so with one process-wide pool its
/// counters are written by every encoding thread and the line bounces
/// between the core's L3 domains (hack/cloud/README.md, the 100k pod-rate
/// variance; pinning the gateway to one domain was 30% less CPU per pod).
/// A pool per thread keeps each thread's counters on its own lines. The
/// descriptor set is under 1 MiB, decoded once per thread.
fn with_pool<R>(f: impl FnOnce(&DescriptorPool) -> R) -> R {
    thread_local! {
        static POOL: DescriptorPool =
            DescriptorPool::decode(karavel_k8s_proto::DESCRIPTORS).expect("vendored descriptors");
    }
    POOL.with(f)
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
        return with_pool(|p| {
            p.get_message_by_name(&format!("k8s.io.apimachinery.pkg.apis.meta.v1.{kind}"))
        });
    }
    let pkg = match group {
        "core" | "" => "k8s.io.api.core".to_string(),
        g => format!(
            "k8s.io.api.{}",
            g.trim_end_matches(".k8s.io").replace('.', "_")
        ),
    };
    with_pool(|p| p.get_message_by_name(&format!("{pkg}.{version}.{kind}")))
}

/// Decode a protobuf request body into the object's JSON.
pub fn decode(body: &[u8]) -> Result<Value, String> {
    let (api_version, kind, inner) = open_envelope(body)?;
    decode_object(&api_version, &kind, &inner)
}

/// Fields Go embeds anonymously with an empty JSON tag, so their JSON is
/// inlined into the parent while the proto nests them (`k8s.io/api`
/// `types.go`, every `json:""` embed in the vendored packages).
const INLINE: &[(&str, &str)] = &[
    ("k8s.io.api.core.v1.Volume", "volumeSource"),
    (
        "k8s.io.api.core.v1.PersistentVolumeSpec",
        "persistentVolumeSource",
    ),
    (
        "k8s.io.api.core.v1.SecretProjection",
        "localObjectReference",
    ),
    (
        "k8s.io.api.core.v1.ConfigMapVolumeSource",
        "localObjectReference",
    ),
    (
        "k8s.io.api.core.v1.ConfigMapProjection",
        "localObjectReference",
    ),
    (
        "k8s.io.api.core.v1.ConfigMapKeySelector",
        "localObjectReference",
    ),
    (
        "k8s.io.api.core.v1.SecretKeySelector",
        "localObjectReference",
    ),
    (
        "k8s.io.api.core.v1.ConfigMapEnvSource",
        "localObjectReference",
    ),
    ("k8s.io.api.core.v1.SecretEnvSource", "localObjectReference"),
    ("k8s.io.api.core.v1.Probe", "handler"),
    (
        "k8s.io.api.core.v1.EphemeralContainer",
        "ephemeralContainerCommon",
    ),
    (
        "k8s.io.api.resource.v1.DeviceClaimConfiguration",
        "deviceConfiguration",
    ),
    (
        "k8s.io.api.resource.v1.DeviceAllocationConfiguration",
        "deviceConfiguration",
    ),
    (
        "k8s.io.api.resource.v1.DeviceClassConfiguration",
        "deviceConfiguration",
    ),
];

fn inline_fields(desc: &MessageDescriptor) -> Vec<&'static str> {
    let n = desc.full_name();
    INLINE
        .iter()
        .filter(|(m, _)| *m == n)
        .map(|(_, f)| *f)
        .collect()
}

fn to_json(msg: &DynamicMessage) -> Value {
    match special(msg) {
        Some(v) => v,
        None => {
            let inline = inline_fields(&msg.descriptor());
            let mut out = Map::new();
            for (fd, val) in msg.fields() {
                if inline.contains(&fd.name()) {
                    if let Some(Value::Object(child)) = val.as_message().map(to_json) {
                        for (k, v) in child {
                            out.entry(k).or_insert(v);
                        }
                    }
                    continue;
                }
                // Go's marshallers write every scalar, so a field a
                // client never set arrives as "" and would be served as
                // `"phase": ""` where the apiserver, marshalling the Go
                // zero value with `omitempty`, shows nothing. Empty strings
                // are dropped; numeric zeros and false are kept, because
                // the pointer-typed fields (`priority: 0`,
                // `tolerationSeconds: 0`) mean something when present and
                // protobuf cannot tell them from an unset plain field.
                if is_empty_string(val) {
                    continue;
                }
                let name = fd.json_name().to_string();
                if let Some(j) = value_to_json(&fd.kind(), val) {
                    out.insert(name, j);
                }
            }
            Value::Object(out)
        }
    }
}

fn is_empty_string(v: &PV) -> bool {
    match v {
        PV::String(s) => s.is_empty(),
        PV::Bytes(b) => b.is_empty(),
        _ => false,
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
        // A zero time is `null`, as Go renders it, not the first second
        // of 1970: a Go client sends one for every time it has not set
        // (an Event's `eventTime`, a Lease's `acquireTime`), and a reader
        // of "1970-01-01" takes it for a time (`kubectl` shows 56y).
        "k8s.io.apimachinery.pkg.apis.meta.v1.Time"
        | "k8s.io.apimachinery.pkg.apis.meta.v1.MicroTime" => {
            let (secs, nanos) = (
                get_i64("seconds").unwrap_or(0),
                get_i32("nanos").unwrap_or(0),
            );
            Some(if secs == 0 && nanos == 0 {
                Value::Null
            } else {
                Value::String(rfc3339(
                    secs,
                    nanos,
                    if name.ends_with("MicroTime") { 6 } else { 0 },
                ))
            })
        }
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

/// Encode an object's JSON as the protobuf message for `api_version` and
/// `kind`: the inverse of [`decode`], without the `Unknown` envelope, which
/// is how the arena holds objects (ARCHITECTURE.md §5). `kind`, `apiVersion`
/// and `metadata.resourceVersion` are not encoded: the first two are the
/// envelope's, the version is the log's and is set on read. Unknown JSON
/// keys are dropped, as the apiserver's decoder drops them.
pub fn encode(api_version: &str, kind: &str, v: &Value) -> Result<Vec<u8>, String> {
    // The store's kinds have static tables (`k8s_static`), which also
    // write the bytes the apiserver would; the rest (options, Status,
    // lists) go through the descriptors.
    if let Some(m) = crate::k8s_static::root(api_version, kind) {
        return crate::k8s_static::encode(m, v).map_err(|e| format!("{kind}: {e}"));
    }
    encode_dynamic(api_version, kind, v)
}

/// [`encode`] through the descriptors, for any kind they have.
pub fn encode_dynamic(api_version: &str, kind: &str, v: &Value) -> Result<Vec<u8>, String> {
    let desc = message_for(api_version, kind)
        .ok_or_else(|| format!("no descriptor for {api_version} {kind}"))?;
    let mut msg = from_json(&desc, v)?;
    if let Some(meta) = msg
        .get_field_by_name_mut("metadata")
        .and_then(|m| m.as_message_mut())
    {
        meta.clear_field_by_name("resourceVersion");
    }
    Ok(msg.encode_to_vec())
}

/// Decode a bare message (no envelope), as stored, back to JSON with the
/// type and version fields set.
pub fn decode_object(api_version: &str, kind: &str, bytes: &[u8]) -> Result<Value, String> {
    if let Some(m) = crate::k8s_static::root(api_version, kind) {
        let mut v = crate::k8s_static::decode(m, bytes).map_err(|e| format!("{kind}: {e}"))?;
        v["apiVersion"] = Value::String(api_version.to_string());
        v["kind"] = Value::String(kind.to_string());
        return Ok(v);
    }
    decode_object_dynamic(api_version, kind, bytes)
}

/// [`decode_object`] through the descriptors.
pub fn decode_object_dynamic(api_version: &str, kind: &str, bytes: &[u8]) -> Result<Value, String> {
    let desc = message_for(api_version, kind)
        .ok_or_else(|| format!("no descriptor for {api_version} {kind}"))?;
    let msg = DynamicMessage::decode(desc, bytes).map_err(|e| format!("{kind}: {e}"))?;
    let mut v = to_json(&msg);
    v["apiVersion"] = Value::String(api_version.to_string());
    v["kind"] = Value::String(kind.to_string());
    Ok(v)
}

fn from_json(desc: &MessageDescriptor, v: &Value) -> Result<DynamicMessage, String> {
    let mut msg = DynamicMessage::new(desc.clone());
    if let Some(sp) = special_from_json(desc, v)? {
        return Ok(sp);
    }
    let Some(obj) = v.as_object() else {
        return Err(format!("{}: expected object", desc.name()));
    };
    let field = |d: &MessageDescriptor, k: &str| {
        d.get_field_by_json_name(k)
            .or_else(|| d.get_field_by_name(k))
    };
    // Keys the parent does not have may belong to an inlined embed.
    for f in inline_fields(desc) {
        let Some(fd) = desc.get_field_by_name(f) else {
            continue;
        };
        let Kind::Message(child) = fd.kind() else {
            continue;
        };
        let mut sub = Map::new();
        for (k, jv) in obj {
            if !jv.is_null() && field(desc, k).is_none() && field(&child, k).is_some() {
                sub.insert(k.clone(), jv.clone());
            }
        }
        if !sub.is_empty() {
            msg.set_field(&fd, PV::Message(from_json(&child, &Value::Object(sub))?));
        }
    }
    for (k, jv) in obj {
        if jv.is_null() {
            continue;
        }
        let Some(fd) = field(desc, k) else {
            continue;
        };
        let pv = if fd.is_map() {
            let Kind::Message(entry) = fd.kind() else {
                continue;
            };
            let vfd = entry.map_entry_value_field();
            let Some(m) = jv.as_object() else {
                return Err(format!("{}.{k}: expected map", desc.name()));
            };
            let mut out = std::collections::HashMap::with_capacity(m.len());
            for (mk, mv) in m {
                if mv.is_null() {
                    continue;
                }
                out.insert(
                    prost_reflect::MapKey::String(mk.clone()),
                    scalar_from_json(&vfd.kind(), mv, &format!("{k}[{mk}]"))?,
                );
            }
            PV::Map(out)
        } else if fd.is_list() {
            let Some(items) = jv.as_array() else {
                return Err(format!("{}.{k}: expected array", desc.name()));
            };
            let mut out = Vec::with_capacity(items.len());
            for it in items {
                out.push(scalar_from_json(&fd.kind(), it, k)?);
            }
            PV::List(out)
        } else {
            scalar_from_json(&fd.kind(), jv, k)?
        };
        msg.set_field(&fd, pv);
    }
    Ok(msg)
}

fn scalar_from_json(kind: &Kind, v: &Value, at: &str) -> Result<PV, String> {
    let num_i64 = |v: &Value| -> Option<i64> {
        v.as_i64()
            .or_else(|| v.as_f64().map(|f| f as i64))
            .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
    };
    Ok(match kind {
        Kind::Message(md) => PV::Message(from_json(md, v)?),
        Kind::String => match v {
            Value::String(s) => PV::String(s.clone()),
            other => PV::String(other.to_string()),
        },
        Kind::Bool => PV::Bool(v.as_bool().ok_or_else(|| format!("{at}: expected bool"))?),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => {
            PV::I32(num_i64(v).ok_or_else(|| format!("{at}: expected int"))? as i32)
        }
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => {
            PV::I64(num_i64(v).ok_or_else(|| format!("{at}: expected int"))?)
        }
        Kind::Uint32 | Kind::Fixed32 => {
            PV::U32(num_i64(v).ok_or_else(|| format!("{at}: expected int"))? as u32)
        }
        Kind::Uint64 | Kind::Fixed64 => {
            PV::U64(num_i64(v).ok_or_else(|| format!("{at}: expected int"))? as u64)
        }
        Kind::Float => PV::F32(v.as_f64().ok_or_else(|| format!("{at}: expected number"))? as f32),
        Kind::Double => PV::F64(v.as_f64().ok_or_else(|| format!("{at}: expected number"))?),
        Kind::Bytes => {
            let s = v
                .as_str()
                .ok_or_else(|| format!("{at}: expected base64 string"))?;
            PV::Bytes(
                base64::engine::general_purpose::STANDARD
                    .decode(s)
                    .map_err(|e| format!("{at}: {e}"))?
                    .into(),
            )
        }
        Kind::Enum(ed) => match v {
            Value::Number(n) => PV::EnumNumber(n.as_i64().unwrap_or(0) as i32),
            Value::String(s) => PV::EnumNumber(
                ed.get_value_by_name(s)
                    .map(|x| x.number())
                    .ok_or_else(|| format!("{at}: unknown enum value {s}"))?,
            ),
            _ => return Err(format!("{at}: expected enum")),
        },
    })
}

/// The inverse of [`special`]: Kubernetes types whose JSON form is not
/// their proto structure.
fn special_from_json(
    desc: &MessageDescriptor,
    v: &Value,
) -> Result<Option<DynamicMessage>, String> {
    let name = desc.full_name();
    let mut msg = DynamicMessage::new(desc.clone());
    let set_str = |msg: &mut DynamicMessage, f: &str, s: String| {
        if let Some(fd) = desc.get_field_by_name(f) {
            msg.set_field(&fd, PV::String(s));
        }
    };
    match name {
        "k8s.io.apimachinery.pkg.api.resource.Quantity" => {
            let s = match v {
                Value::String(s) => s.clone(),
                Value::Number(n) => n.to_string(),
                _ => return Err("Quantity: expected string".into()),
            };
            let s = crate::k8s_static::quantity::canonical(&s)?.into_owned();
            set_str(&mut msg, "string", s);
            Ok(Some(msg))
        }
        "k8s.io.apimachinery.pkg.apis.meta.v1.Time"
        | "k8s.io.apimachinery.pkg.apis.meta.v1.MicroTime" => {
            let s = v.as_str().ok_or("Time: expected string")?;
            let (secs, nanos) = parse_rfc3339(s).ok_or_else(|| format!("bad time {s:?}"))?;
            if let Some(fd) = desc.get_field_by_name("seconds") {
                msg.set_field(&fd, PV::I64(secs));
            }
            if let Some(fd) = desc.get_field_by_name("nanos") {
                msg.set_field(&fd, PV::I32(nanos));
            }
            Ok(Some(msg))
        }
        "k8s.io.apimachinery.pkg.util.intstr.IntOrString" => {
            let (ty, iv, sv) = match v {
                Value::Number(n) => (0, n.as_i64().unwrap_or(0) as i32, String::new()),
                Value::String(s) => (1, 0, s.clone()),
                _ => return Err("IntOrString: expected number or string".into()),
            };
            if let Some(fd) = desc.get_field_by_name("type") {
                msg.set_field(&fd, PV::I64(ty));
            }
            if let Some(fd) = desc.get_field_by_name("intVal") {
                msg.set_field(&fd, PV::I32(iv));
            }
            set_str(&mut msg, "strVal", sv);
            Ok(Some(msg))
        }
        "k8s.io.apimachinery.pkg.runtime.RawExtension"
        | "k8s.io.apimachinery.pkg.apis.meta.v1.FieldsV1" => {
            let raw = serde_json::to_vec(v).map_err(|e| e.to_string())?;
            if let Some(fd) = desc
                .get_field_by_name("raw")
                .or_else(|| desc.get_field_by_name("Raw"))
            {
                msg.set_field(&fd, PV::Bytes(raw.into()));
            }
            Ok(Some(msg))
        }
        _ => Ok(None),
    }
}

/// `YYYY-MM-DDTHH:MM:SS[.frac]Z` (what Kubernetes writes) to Unix seconds
/// and nanoseconds. Offsets other than `Z` are accepted as `±HH:MM`.
pub fn parse_rfc3339(s: &str) -> Option<(i64, i32)> {
    let b = s.as_bytes();
    let digits = |a: usize, n: usize| -> Option<i64> {
        let d = b.get(a..a + n)?;
        d.iter().all(u8::is_ascii_digit).then_some(())?;
        s[a..a + n].parse().ok()
    };
    let mark = |i: usize, c: &[u8]| b.get(i).is_some_and(|b| c.contains(b));
    let num = |a: usize, n: usize, max: i64| digits(a, n).filter(|v| *v <= max);
    let (y, m, d) = (num(0, 4, 9999)?, num(5, 2, 12)?, digits(8, 2)?);
    let (hh, mm, ss) = (num(11, 2, 23)?, num(14, 2, 59)?, num(17, 2, 59)?);
    let marks = mark(4, b"-") && mark(7, b"-") && mark(10, b"Tt") && mark(13, b":");
    let month = match m {
        0 => 0,
        2 if y % 4 == 0 && (y % 100 != 0 || y % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    if !marks || !mark(16, b":") || !(1..=month).contains(&d) {
        return None;
    }
    let mut i = 19;
    let mut nanos: i32 = 0;
    if mark(i, b".") {
        i += 1;
        let start = i;
        while b.get(i).is_some_and(u8::is_ascii_digit) {
            i += 1;
        }
        // Nine digits are nanoseconds; more say nothing we keep.
        let frac = &s[start..i.min(start + 9)];
        nanos = frac.parse::<i32>().ok()? * 10i32.pow(9 - frac.len() as u32);
    }
    let offset = match b.get(i) {
        Some(b'Z' | b'z') => {
            i += 1;
            0
        }
        Some(sign @ (b'+' | b'-')) => {
            let (oh, om) = (num(i + 1, 2, 23)?, num(i + 4, 2, 59)?);
            mark(i + 3, b":").then_some(())?;
            i += 6;
            let o = oh * 3600 + om * 60;
            if *sign == b'+' {
                o
            } else {
                -o
            }
        }
        _ => return None,
    };
    if i != b.len() {
        return None;
    }
    // Days from civil (Howard Hinnant).
    let (y, m) = if m <= 2 { (y - 1, m + 9) } else { (y, m - 3) };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * m + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146097 + doe - 719468;
    let secs = days * 86400 + hh * 3600 + mm * 60 + ss - offset;
    // In UTC the year has four digits too, or it could not be written.
    (-62_167_219_200..=253_402_300_799)
        .contains(&secs)
        .then_some((secs, nanos))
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

    /// A time a Go client left unset is `null` in JSON, and `null` reads
    /// back as unset.
    #[test]
    fn a_zero_time_is_null() {
        let ev = core::Event {
            metadata: Some(meta::ObjectMeta {
                name: Some("e".into()),
                ..Default::default()
            }),
            event_time: Some(meta::MicroTime {
                seconds: Some(0),
                nanos: Some(0),
            }),
            first_timestamp: Some(meta::Time {
                seconds: Some(1_700_000_000),
                nanos: Some(0),
            }),
            last_timestamp: Some(meta::Time::default()),
            ..Default::default()
        };
        let v = decode_object("v1", "Event", &ev.encode_to_vec()).unwrap();
        assert!(v["eventTime"].is_null(), "{v}");
        assert!(v["lastTimestamp"].is_null(), "{v}");
        assert_eq!(v["firstTimestamp"], "2023-11-14T22:13:20Z");
        let back = core::Event::decode(&encode("v1", "Event", &v).unwrap()[..]).unwrap();
        assert!(back.event_time.is_none_or(|t| t.seconds.unwrap_or(0) == 0));
        assert_eq!(back.first_timestamp.unwrap().seconds, Some(1_700_000_000));
    }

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
        // A struct is never dropped by omitempty: the apiserver shows
        // `"spec": {}` for a node with no spec.
        assert_eq!(v["spec"], serde_json::json!({}));
    }

    /// Every time that is taken can be written, and read again.
    #[test]
    fn times_are_times() {
        for s in [
            "0",
            "2026-10-25",
            "2026-10-25T00:00:07",
            "2026-10-25T00:00:07.Z",
            "2026-10-25T00:00:07Z junk",
            "2026-10-25x00x00x07Z",
            "2026-13-25T00:00:07Z",
            "2026-02-29T00:00:07Z",
            "2026-10-25T24:00:07Z",
            "2026-10-25T00:00:60Z",
            "+026-10-25T00:00:07Z",
            "2026-10-25T00:00:07+1:00",
            "9999-12-31T23:59:59-01:00",
            "0000-01-01T00:00:00+01:00",
        ] {
            assert_eq!(parse_rfc3339(s), None, "{s}");
        }
        for s in [
            "0001-01-01T00:00:00.000000Z",
            "2024-02-29T23:59:59.999999Z",
            "9999-12-31T23:59:59.000000Z",
        ] {
            let (secs, nanos) = parse_rfc3339(s).expect(s);
            assert_eq!(rfc3339(secs, nanos, 6), s);
        }
    }

    #[test]
    fn json_to_proto_round_trip() {
        let v = serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {
                "name": "p1", "namespace": "default", "resourceVersion": "77",
                "uid": "u-1", "labels": {"app": "web"},
                "creationTimestamp": "2026-10-24T16:49:12Z",
                "deletionGracePeriodSeconds": 5,
                "ownerReferences": [{"apiVersion": "v1", "kind": "Pod", "name": "p0", "uid": "u-0"}]
            },
            "spec": {
                "nodeName": "n7", "terminationGracePeriodSeconds": 30, "enableServiceLinks": true,
                "containers": [{"name": "c", "image": "busybox",
                    "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}},
                    "ports": [{"containerPort": 80, "protocol": "TCP"}],
                    "livenessProbe": {"httpGet": {"port": "http"}}}],
                "tolerations": [{"key": "k", "operator": "Exists", "effect": "NoSchedule"}],
                "volumes": [{"name": "v", "emptyDir": {}}, {"name": "cm", "configMap": {"name": "c1", "optional": true}}]
            },
            "status": {"phase": "Running", "podIP": "10.0.0.1",
                "conditions": [{"type": "Ready", "status": "True", "lastTransitionTime": "2026-10-24T16:49:12.123456Z"}]}
        });
        let bytes = encode("v1", "Pod", &v).unwrap();
        let back = decode_object("v1", "Pod", &bytes).unwrap();
        assert_eq!(back["metadata"]["name"], "p1");
        assert!(back["metadata"]["resourceVersion"].is_null());
        assert_eq!(back["metadata"]["labels"]["app"], "web");
        assert_eq!(
            back["metadata"]["creationTimestamp"],
            "2026-10-24T16:49:12Z"
        );
        assert_eq!(back["metadata"]["deletionGracePeriodSeconds"], 5);
        assert_eq!(back["metadata"]["ownerReferences"][0]["uid"], "u-0");
        assert_eq!(back["spec"]["nodeName"], "n7");
        assert_eq!(back["spec"]["enableServiceLinks"], true);
        assert_eq!(
            back["spec"]["containers"][0]["resources"]["requests"]["cpu"],
            "100m"
        );
        assert_eq!(
            back["spec"]["containers"][0]["ports"][0]["containerPort"],
            80
        );
        assert_eq!(
            back["spec"]["containers"][0]["livenessProbe"]["httpGet"]["port"],
            "http"
        );
        assert_eq!(back["spec"]["tolerations"][0]["operator"], "Exists");
        assert!(back["spec"]["volumes"][0]["emptyDir"].is_object());
        assert!(back["spec"]["volumes"][0]["volumeSource"].is_null());
        assert_eq!(back["spec"]["volumes"][1]["configMap"]["name"], "c1");
        assert_eq!(back["spec"]["volumes"][1]["configMap"]["optional"], true);
        assert_eq!(back["status"]["phase"], "Running");
        assert_eq!(
            back["status"]["conditions"][0]["lastTransitionTime"],
            "2026-10-24T16:49:12Z"
        );
        // The applier's partial decode reads the same bytes.
        let p =
            karavel_core::state::partial::decode(karavel_core::state::partial::Layout::Pod, &bytes)
                .unwrap();
        assert_eq!(p.name, "p1");
        assert_eq!(p.node_name, "n7");
        assert_eq!(p.labels, vec![("app", "web")]);
        assert!(!p.deletion_timestamp);
        assert_eq!(
            parse_rfc3339("2023-11-14T22:13:20Z"),
            Some((1_700_000_000, 0))
        );
        assert_eq!(
            parse_rfc3339("2023-11-14T22:13:20.5Z"),
            Some((1_700_000_000, 500_000_000))
        );
        assert_eq!(
            parse_rfc3339("2023-11-14T23:13:20+01:00"),
            Some((1_700_000_000, 0))
        );
        assert_eq!(rfc3339(1_700_000_000, 0, 0), "2023-11-14T22:13:20Z");
        // Appending ObjectMeta { resourceVersion } merges into the stored
        // message; the envelope round-trips through the body decoder.
        let versioned = with_rv(&bytes, 4242);
        let env = envelope("v1", "Pod", &versioned);
        let v2 = decode(&env).unwrap();
        assert_eq!(v2["kind"], "Pod");
        assert_eq!(v2["metadata"]["resourceVersion"], "4242");
        assert_eq!(v2["metadata"]["name"], "p1");
        assert_eq!(v2["spec"]["nodeName"], "n7");
        let (av, kd, raw) = open_envelope(&env).unwrap();
        assert_eq!((av.as_str(), kd.as_str()), ("v1", "Pod"));
        assert_eq!(raw, versioned);
        let frame = watch_frame("ADDED", &env);
        assert_eq!(
            u32::from_be_bytes(frame[..4].try_into().unwrap()) as usize,
            frame.len() - 4
        );
        let lm = list_message(7, [versioned.clone()].into_iter());
        let list = decode_object("v1", "PodList", &lm).unwrap();
        assert_eq!(list["metadata"]["resourceVersion"], "7");
        assert_eq!(list["items"][0]["metadata"]["name"], "p1");
    }
}

#[cfg(test)]
pub(crate) mod timing {
    //! `cargo test --release -p karavel-gateway timing -- --ignored --nocapture`:
    //! where the dynamic JSON ↔ protobuf conversion spends its time.
    use super::*;
    use prost::Message as _;
    use std::time::Instant;

    pub(crate) fn pod_json(containers: usize) -> Value {
        let cs: Vec<Value> = (0..containers).map(|i| serde_json::json!({
            "name": format!("c{i}"), "image": "registry.k8s.io/pause:3.10",
            "imagePullPolicy": "IfNotPresent", "terminationMessagePath": "/dev/termination-log",
            "terminationMessagePolicy": "File",
            "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "200m", "memory": "128Mi"}},
            "ports": [{"containerPort": 8080, "protocol": "TCP", "name": "http"}],
            "env": [{"name": "A", "value": "1"}, {"name": "B", "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.name"}}}],
            "volumeMounts": [{"name": "data", "mountPath": "/data"}, {"name": "kube-api-access-x", "mountPath": "/var/run/secrets/kubernetes.io/serviceaccount", "readOnly": true}],
            "livenessProbe": {"httpGet": {"path": "/healthz", "port": 8080}, "periodSeconds": 10},
        })).collect();
        serde_json::json!({
            "apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "web-7d9f8c6b5-abcde", "namespace": "default", "uid": "00000000-0000-4000-8000-000000000001",
                "labels": {"app": "web", "pod-template-hash": "7d9f8c6b5", "tier": "frontend"},
                "annotations": {"kubectl.kubernetes.io/restartedAt": "2026-10-24T00:00:00Z"},
                "creationTimestamp": "2026-10-24T16:49:12Z",
                "ownerReferences": [{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web-7d9f8c6b5", "uid": "u-0", "controller": true, "blockOwnerDeletion": true}]},
            "spec": {"nodeName": "kwok-node-12345", "restartPolicy": "Always", "dnsPolicy": "ClusterFirst", "schedulerName": "default-scheduler",
                "terminationGracePeriodSeconds": 30, "enableServiceLinks": true, "serviceAccountName": "default", "priority": 0, "preemptionPolicy": "PreemptLowerPriority",
                "securityContext": {}, "tolerations": [{"key": "node.kubernetes.io/not-ready", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300}, {"key": "node.kubernetes.io/unreachable", "operator": "Exists", "effect": "NoExecute", "tolerationSeconds": 300}],
                "containers": cs,
                "volumes": [{"name": "data", "emptyDir": {}}, {"name": "kube-api-access-x", "projected": {"defaultMode": 420, "sources": [{"serviceAccountToken": {"expirationSeconds": 3607, "path": "token"}}, {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}}]}}]},
            "status": {"phase": "Running", "podIP": "10.244.1.17", "podIPs": [{"ip": "10.244.1.17"}], "hostIP": "10.0.0.41", "startTime": "2026-10-24T16:49:13Z", "qosClass": "Burstable",
                "conditions": [{"type": "PodReadyToStartContainers", "status": "True", "lastTransitionTime": "2026-10-24T16:49:13Z"}, {"type": "Initialized", "status": "True", "lastTransitionTime": "2026-10-24T16:49:13Z"}, {"type": "Ready", "status": "True", "lastTransitionTime": "2026-10-24T16:49:14Z"}, {"type": "ContainersReady", "status": "True", "lastTransitionTime": "2026-10-24T16:49:14Z"}, {"type": "PodScheduled", "status": "True", "lastTransitionTime": "2026-10-24T16:49:12Z"}],
                "containerStatuses": (0..containers).map(|i| serde_json::json!({"name": format!("c{i}"), "ready": true, "restartCount": 0, "started": true, "image": "registry.k8s.io/pause:3.10", "imageID": "sha256:abc", "containerID": "fake://123", "state": {"running": {"startedAt": "2026-10-24T16:49:14Z"}}})).collect::<Vec<_>>()}
        })
    }

    fn node_json() -> Value {
        serde_json::json!({
            "apiVersion": "v1", "kind": "Node",
            "metadata": {"name": "kwok-node-12345", "uid": "00000000-0000-4000-8000-000000000002", "creationTimestamp": "2026-10-24T16:49:12Z",
                "labels": {"kubernetes.io/arch": "amd64", "kubernetes.io/os": "linux", "kubernetes.io/hostname": "kwok-node-12345", "kubernetes.io/role": "agent", "beta.kubernetes.io/arch": "amd64", "beta.kubernetes.io/os": "linux", "node-role.kubernetes.io/agent": "", "type": "kwok", "kwok-group": "1"},
                "annotations": {"node.alpha.kubernetes.io/ttl": "300", "kwok.x-k8s.io/node": "fake"}},
            "spec": {"taints": [{"key": "kwok.x-k8s.io/node", "value": "fake", "effect": "NoSchedule"}]},
            "status": {"capacity": {"cpu": "32", "memory": "256Gi", "pods": "32"}, "allocatable": {"cpu": "32", "memory": "256Gi", "pods": "32"}, "phase": "Running",
                "nodeInfo": {"architecture": "amd64", "operatingSystem": "linux", "kubeletVersion": "fake", "kubeProxyVersion": "fake"},
                "addresses": [{"type": "InternalIP", "address": "10.0.0.1"}, {"type": "Hostname", "address": "kwok-node-12345"}],
                "daemonEndpoints": {"kubeletEndpoint": {"Port": 10247}},
                "conditions": [{"type": "Ready", "status": "True", "reason": "KubeletReady", "message": "kubelet is posting ready status", "lastHeartbeatTime": "2026-10-24T16:49:12Z", "lastTransitionTime": "2026-10-24T16:49:12Z"},
                    {"type": "MemoryPressure", "status": "False", "reason": "KubeletHasSufficientMemory", "lastHeartbeatTime": "2026-10-24T16:49:12Z", "lastTransitionTime": "2026-10-24T16:49:12Z"},
                    {"type": "DiskPressure", "status": "False", "reason": "KubeletHasNoDiskPressure", "lastHeartbeatTime": "2026-10-24T16:49:12Z", "lastTransitionTime": "2026-10-24T16:49:12Z"},
                    {"type": "PIDPressure", "status": "False", "reason": "KubeletHasSufficientPID", "lastHeartbeatTime": "2026-10-24T16:49:12Z", "lastTransitionTime": "2026-10-24T16:49:12Z"},
                    {"type": "NetworkUnavailable", "status": "False", "reason": "RouteCreated", "lastHeartbeatTime": "2026-10-24T16:49:12Z", "lastTransitionTime": "2026-10-24T16:49:12Z"}]}
        })
    }

    fn time<R>(n: usize, mut f: impl FnMut() -> R) -> f64 {
        let t = Instant::now();
        for _ in 0..n {
            std::hint::black_box(f());
        }
        t.elapsed().as_secs_f64() * 1e6 / n as f64
    }

    #[test]
    #[ignore]
    fn conversion_costs() {
        for (name, kind, v) in [
            ("pod(2 containers)", "Pod", pod_json(2)),
            ("node", "Node", node_json()),
        ] {
            let json = serde_json::to_vec(&v).unwrap();
            let bytes = encode_dynamic("v1", kind, &v).unwrap();
            let desc = message_for("v1", kind).unwrap();
            let n = 2000;
            println!("{name}: json {} B, proto {} B", json.len(), bytes.len());
            println!("  JSON->proto: parse {:.1} µs, from_json {:.1} µs, encode_to_vec {:.1} µs, total {:.1} µs",
                time(n, || serde_json::from_slice::<Value>(&json).unwrap()),
                time(n, || from_json(&desc, &v).unwrap()),
                { let m = from_json(&desc, &v).unwrap(); time(n, || m.encode_to_vec()) },
                time(n, || encode_dynamic("v1", kind, &serde_json::from_slice::<Value>(&json).unwrap()).unwrap()));
            println!(
                "  proto->JSON: decode {:.1} µs, to_json {:.1} µs, to_vec {:.1} µs, total {:.1} µs",
                time(n, || DynamicMessage::decode(desc.clone(), &bytes[..])
                    .unwrap()),
                {
                    let m = DynamicMessage::decode(desc.clone(), &bytes[..]).unwrap();
                    time(n, || to_json(&m))
                },
                time(n, || serde_json::to_vec(&v).unwrap()),
                time(n, || serde_json::to_vec(
                    &decode_object_dynamic("v1", kind, &bytes).unwrap()
                )
                .unwrap())
            );
            let m = crate::k8s_static::root("v1", kind).unwrap();
            let sbytes = crate::k8s_static::encode(m, &v).unwrap();
            println!(
                "  static tables: JSON->proto {:.1} µs, proto->JSON {:.1} µs, proto->text {:.1} µs (proto {} B); dynamic: {:.1} / {:.1} µs",
                time(n, || crate::k8s_static::encode(m, &v).unwrap()),
                time(n, || crate::k8s_static::decode(m, &sbytes).unwrap()),
                time(n, || crate::k8s_static::render(m, "v1", kind, &sbytes, Some(77)).unwrap()),
                sbytes.len(),
                time(n, || encode_dynamic("v1", kind, &v).unwrap()),
                time(n, || decode_object_dynamic("v1", kind, &bytes).unwrap()),
            );
            // What a patch pays around the patch itself (`Store::modify`).
            let text = crate::k8s_static::render(m, "v1", kind, &sbytes, Some(77)).unwrap();
            let parsed: Value = serde_json::from_slice(&text).unwrap();
            println!(
                "  patch stages: text->Value {:.1} µs, proto->Value {:.1} µs, clone {:.1} µs, Value->text {:.1} µs",
                time(n, || serde_json::from_slice::<Value>(&text).unwrap()),
                time(n, || crate::k8s_static::decode(m, &sbytes).unwrap()),
                time(n, || parsed.clone()),
                time(n, || serde_json::to_vec(&parsed).unwrap()),
            );
            println!(
                "  static prost: decode+encode {:.1} µs, partial decode {:.1} µs",
                if kind == "Pod" {
                    time(n, || {
                        let p = karavel_k8s_proto::k8s::io::api::core::v1::Pod::decode(&bytes[..])
                            .unwrap();
                        p.encode_to_vec()
                    })
                } else {
                    time(n, || {
                        let p = karavel_k8s_proto::k8s::io::api::core::v1::Node::decode(&bytes[..])
                            .unwrap();
                        p.encode_to_vec()
                    })
                },
                time(n, || karavel_core::state::partial::decode(
                    if kind == "Pod" {
                        karavel_core::state::partial::Layout::Pod
                    } else {
                        karavel_core::state::partial::Layout::Node
                    },
                    &bytes
                )
                .unwrap()
                .name
                .len())
            );
        }
    }
}
