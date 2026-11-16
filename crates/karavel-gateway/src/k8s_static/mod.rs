//! JSON ↔ protobuf for the store's kinds without reflection: a walker over
//! the wire format driven by static tables (`tables.rs`) that
//! `hack/protogen` generates from the Go types of `k8s.io/api`.
//!
//! The tables carry what the protobuf descriptors do not: how the
//! apiserver renders a field as JSON, which follows the Go struct. A
//! pointer field is rendered when present, even if zero (`priority: 0`);
//! a plain field is always present in Go, so it is rendered unless its
//! `omitempty` / `omitzero` says otherwise, including `"image": ""` and
//! `restartCount: 0` where the field has no `omitempty`; a struct is never
//! dropped by `omitempty` (`"status": {}`). Encoding is what gogo-protobuf
//! writes for the Go value the JSON decodes to: fields in number order,
//! every plain scalar and struct even when zero, map keys sorted. The bytes
//! are the apiserver's own for the same object, which the fixtures check
//! against Go itself (`fixtures/`, `hack/protogen/gen.sh`).
//!
//! A `Quantity` is written in Go's canonical form (`0.1` is `100m`,
//! `quantity.rs`). What stays different: a
//! `RawExtension` is re-serialized compactly; a `Time` of exactly the
//! epoch reads as unset (`null`), as a zero `Time` does.

pub mod quantity;
mod render;
#[rustfmt::skip]
mod tables;

use base64::Engine;
use serde_json::{Map, Value};

pub use render::render;
pub use tables::{MSGS, ROOTS};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ty {
    Str,
    Bool,
    I32,
    I64,
    F64,
    Bytes,
    Msg(u16),
}

/// How the Go field holds its type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Card {
    /// A plain field: always there in Go, zero when the wire has none.
    Value,
    /// A pointer: nil when the wire has none.
    Ptr,
    /// A slice (not `[]byte`).
    Rep,
    /// A `map[string]T`.
    Map,
}

/// The JSON tag's option.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Omit {
    No,
    Empty,
    Zero,
}

/// Types whose JSON (and protobuf) Go writes by hand.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Special {
    None,
    /// `Timestamp { seconds = 1, nanos = 2 }`; RFC 3339 to the second.
    Time,
    /// The same, to the microsecond.
    MicroTime,
    /// `{ string = 1 }`.
    Quantity,
    /// `{ type = 1, intVal = 2, strVal = 3 }`; a number or a string.
    IntOrString,
    /// `{ raw = 1 }`: embedded JSON (`RawExtension`, `FieldsV1`).
    Raw,
}

pub struct Field {
    pub num: u32,
    pub json: &'static str,
    pub ty: Ty,
    pub card: Card,
    pub omit: Omit,
    /// A Go embed with `json:",inline"`: its fields are the parent's in JSON.
    pub inline: bool,
}

pub struct Msg {
    pub name: &'static str,
    pub special: Special,
    /// Field number → index into `fields`, 255 for none.
    pub by_num: &'static [u8],
    pub fields: &'static [Field],
}

/// The table for a store kind, if it has one.
pub fn root(api_version: &str, kind: &str) -> Option<u16> {
    ROOTS
        .iter()
        .find(|(a, k, _)| *a == api_version && *k == kind)
        .map(|r| r.2)
}

// ---------------------------------------------------------------- decode

fn varint(b: &[u8], i: &mut usize) -> Result<u64, String> {
    let mut v = 0u64;
    let mut shift = 0;
    loop {
        let byte = *b.get(*i).ok_or("truncated varint")?;
        *i += 1;
        v |= ((byte & 0x7f) as u64) << shift;
        if byte < 0x80 {
            return Ok(v);
        }
        shift += 7;
        if shift > 63 {
            return Err("varint too long".into());
        }
    }
}

/// One field occurrence on the wire.
#[derive(Clone, Copy)]
enum Wire<'a> {
    Varint(u64),
    Fixed64(u64),
    Fixed32(u32),
    Len(&'a [u8]),
}

fn next<'a>(b: &'a [u8], i: &mut usize) -> Result<(u32, Wire<'a>), String> {
    let key = varint(b, i)?;
    let num = (key >> 3) as u32;
    let w = match key & 7 {
        0 => Wire::Varint(varint(b, i)?),
        1 => {
            let s = b.get(*i..*i + 8).ok_or("truncated fixed64")?;
            *i += 8;
            Wire::Fixed64(u64::from_le_bytes(s.try_into().unwrap()))
        }
        2 => {
            let n = varint(b, i)? as usize;
            let s = b.get(*i..*i + n).ok_or("truncated field")?;
            *i += n;
            Wire::Len(s)
        }
        5 => {
            let s = b.get(*i..*i + 4).ok_or("truncated fixed32")?;
            *i += 4;
            Wire::Fixed32(u32::from_le_bytes(s.try_into().unwrap()))
        }
        t => return Err(format!("wire type {t}")),
    };
    Ok((num, w))
}

/// Decode a message as stored to the apiserver's JSON for it.
pub fn decode(m: u16, b: &[u8]) -> Result<Value, String> {
    decode_msg(m, b).map(|(v, _)| v)
}

fn as_u64(w: Wire) -> Result<u64, String> {
    match w {
        Wire::Varint(v) | Wire::Fixed64(v) => Ok(v),
        Wire::Fixed32(v) => Ok(v as u64),
        Wire::Len(_) => Err("expected a number, found a length-delimited field".into()),
    }
}

fn as_len<'a>(w: Wire<'a>) -> Result<&'a [u8], String> {
    match w {
        Wire::Len(s) => Ok(s),
        _ => Err("expected a length-delimited field".into()),
    }
}

/// A scalar of `ty` from one occurrence; `(json, zero)`.
fn scalar(ty: Ty, w: Wire) -> Result<(Value, bool), String> {
    Ok(match ty {
        Ty::Str => {
            let s = std::str::from_utf8(as_len(w)?).map_err(|e| e.to_string())?;
            (Value::String(s.to_string()), s.is_empty())
        }
        Ty::Bool => {
            let v = as_u64(w)? != 0;
            (Value::Bool(v), !v)
        }
        Ty::I32 => {
            let v = as_u64(w)? as i32;
            (Value::from(v), v == 0)
        }
        Ty::I64 => {
            let v = as_u64(w)? as i64;
            (Value::from(v), v == 0)
        }
        Ty::F64 => {
            let v = f64::from_bits(as_u64(w)?);
            (Value::from(v), v == 0.0)
        }
        Ty::Bytes => {
            let s = as_len(w)?;
            (
                Value::String(base64::engine::general_purpose::STANDARD.encode(s)),
                s.is_empty(),
            )
        }
        Ty::Msg(m) => decode_msg(m, as_len(w)?)?,
    })
}

/// The Go zero value of a plain field of `ty`, rendered.
fn zero(ty: Ty) -> Result<Value, String> {
    Ok(match ty {
        Ty::Str => Value::String(String::new()),
        Ty::Bool => Value::Bool(false),
        Ty::I32 | Ty::I64 => Value::from(0),
        Ty::F64 => Value::from(0.0),
        Ty::Bytes => Value::Null,
        Ty::Msg(m) => decode_msg(m, &[])?.0,
    })
}

/// Occurrences of one message's fields, in wire order.
type Occ<'a> = Vec<(u8, Wire<'a>)>;

/// `(json, zero)`: zero is Go's "is the zero value" for `omitzero`.
fn decode_msg(mi: u16, b: &[u8]) -> Result<(Value, bool), String> {
    let m = &MSGS[mi as usize];
    if m.special != Special::None {
        return decode_special(m, b);
    }
    let mut occ: Occ = Vec::with_capacity(m.fields.len());
    let mut i = 0;
    while i < b.len() {
        let (num, w) = next(b, &mut i)?;
        match m.by_num.get(num as usize) {
            Some(&j) if j != 255 => occ.push((j, w)),
            _ => {} // unknown: dropped, as Go does
        }
    }
    // Wire order is field order but for merged occurrences (a second
    // ObjectMeta carrying the resourceVersion): group them, keeping the
    // order within a field.
    if !occ.windows(2).all(|p| p[0].0 <= p[1].0) {
        occ.sort_by_key(|o| o.0);
    }
    let mut out = Map::new();
    let mut all_zero = true;
    let mut k = 0;
    for (j, f) in m.fields.iter().enumerate() {
        let start = k;
        while k < occ.len() && occ[k].0 as usize == j {
            k += 1;
        }
        let group = &occ[start..k];
        let (v, z) = decode_field(f, group)?;
        all_zero &= z;
        match v {
            None => {}
            Some(Value::Object(child)) if f.inline => {
                for (ck, cv) in child {
                    out.entry(ck).or_insert(cv);
                }
            }
            Some(_) if f.inline => {}
            Some(v) => {
                out.insert(f.json.to_string(), v);
            }
        }
    }
    Ok((Value::Object(out), all_zero))
}

/// One field: what goes in the JSON (`None` = omitted) and whether the
/// Go value is zero.
fn decode_field(f: &Field, group: &[(u8, Wire)]) -> Result<(Option<Value>, bool), String> {
    match f.card {
        Card::Value | Card::Ptr => {
            if group.is_empty() {
                if f.card == Card::Ptr || f.ty == Ty::Bytes {
                    // nil
                    return Ok((
                        if f.omit == Omit::No {
                            Some(Value::Null)
                        } else {
                            None
                        },
                        true,
                    ));
                }
                let v = zero(f.ty)?;
                return Ok((render_value(f, v, true), true));
            }
            let (v, z) = if let Ty::Msg(m) = f.ty {
                // Repeated occurrences of an embedded message merge, which
                // for the wire is concatenation.
                if group.len() == 1 {
                    decode_msg(m, as_len(group[0].1)?)?
                } else {
                    let mut cat = Vec::new();
                    for (_, w) in group {
                        cat.extend_from_slice(as_len(*w)?);
                    }
                    decode_msg(m, &cat)?
                }
            } else {
                scalar(f.ty, group[group.len() - 1].1)?
            };
            if f.card == Card::Ptr {
                // A non-nil pointer: rendered whatever it points to.
                return Ok((Some(v), false));
            }
            Ok((render_value(f, v, z), z))
        }
        Card::Rep => {
            if group.is_empty() {
                return Ok((nil(f), true));
            }
            let mut items = Vec::with_capacity(group.len());
            for (_, w) in group {
                match (f.ty, w) {
                    // Packed numbers, which proto2 decoders accept too.
                    (Ty::I32 | Ty::I64 | Ty::Bool, Wire::Len(s)) => {
                        let mut i = 0;
                        while i < s.len() {
                            items.push(scalar(f.ty, Wire::Varint(varint(s, &mut i)?))?.0);
                        }
                    }
                    _ => items.push(scalar(f.ty, *w)?.0),
                }
            }
            Ok((Some(Value::Array(items)), false))
        }
        Card::Map => {
            if group.is_empty() {
                return Ok((nil(f), true));
            }
            let mut out = Map::new();
            for (_, w) in group {
                let e = as_len(*w)?;
                let (mut key, mut val) = (String::new(), None);
                let mut i = 0;
                while i < e.len() {
                    match next(e, &mut i)? {
                        (1, w) => {
                            key = std::str::from_utf8(as_len(w)?)
                                .map_err(|e| e.to_string())?
                                .to_string()
                        }
                        (2, w) => val = Some(w),
                        _ => {}
                    }
                }
                let v = match val {
                    Some(w) => scalar(f.ty, w)?.0,
                    None => zero(f.ty)?,
                };
                out.insert(key, v);
            }
            Ok((Some(Value::Object(out)), false))
        }
    }
}

/// An absent slice or map: nil.
fn nil(f: &Field) -> Option<Value> {
    if f.omit == Omit::No {
        Some(Value::Null)
    } else {
        None
    }
}

/// A plain field's value after its `omitempty` / `omitzero`.
fn render_value(f: &Field, v: Value, zero: bool) -> Option<Value> {
    match f.omit {
        Omit::No => Some(v),
        // encoding/json's omitempty never drops a struct.
        Omit::Empty if matches!(f.ty, Ty::Msg(_)) => Some(v),
        Omit::Empty | Omit::Zero if zero => None,
        _ => Some(v),
    }
}

fn decode_special(m: &Msg, b: &[u8]) -> Result<(Value, bool), String> {
    let mut i = 0;
    match m.special {
        Special::Time | Special::MicroTime => {
            let (mut secs, mut nanos) = (0i64, 0i32);
            while i < b.len() {
                match next(b, &mut i)? {
                    (1, w) => secs = as_u64(w)? as i64,
                    (2, w) => nanos = as_u64(w)? as i32,
                    _ => {}
                }
            }
            if secs == 0 && nanos == 0 {
                return Ok((Value::Null, true));
            }
            let frac = if m.special == Special::MicroTime {
                6
            } else {
                0
            };
            Ok((
                Value::String(crate::proto::rfc3339(secs, nanos, frac)),
                false,
            ))
        }
        Special::Quantity => {
            let mut s: &[u8] = b"";
            while i < b.len() {
                if let (1, w) = next(b, &mut i)? {
                    s = as_len(w)?;
                }
            }
            let s = std::str::from_utf8(s).map_err(|e| e.to_string())?;
            let z = s.is_empty() || s.trim_start_matches(['0', '.']).is_empty();
            Ok((
                Value::String(if s.is_empty() { "0".into() } else { s.into() }),
                z,
            ))
        }
        Special::IntOrString => {
            let (mut ty, mut iv, mut sv) = (0i64, 0i32, String::new());
            while i < b.len() {
                match next(b, &mut i)? {
                    (1, w) => ty = as_u64(w)? as i64,
                    (2, w) => iv = as_u64(w)? as i32,
                    (3, w) => {
                        sv = std::str::from_utf8(as_len(w)?)
                            .map_err(|e| e.to_string())?
                            .to_string()
                    }
                    _ => {}
                }
            }
            let z = ty == 0 && iv == 0 && sv.is_empty();
            Ok((
                if ty == 1 {
                    Value::String(sv)
                } else {
                    Value::from(iv)
                },
                z,
            ))
        }
        Special::Raw => {
            let mut raw = None;
            while i < b.len() {
                if let (1, w) = next(b, &mut i)? {
                    raw = Some(as_len(w)?);
                }
            }
            Ok(match raw {
                None => (Value::Null, true),
                Some(r) => (serde_json::from_slice(r).unwrap_or(Value::Null), false),
            })
        }
        Special::None => unreachable!(),
    }
}

// ---------------------------------------------------------------- encode

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_key(out: &mut Vec<u8>, num: u32, wt: u8) {
    put_varint(out, ((num as u64) << 3) | wt as u64);
}

/// Write a length-delimited body produced by `f` after the key: one byte
/// is reserved for the length, and the body moved if it needs more.
fn put_len(
    out: &mut Vec<u8>,
    num: u32,
    f: impl FnOnce(&mut Vec<u8>) -> Result<(), String>,
) -> Result<(), String> {
    put_key(out, num, 2);
    let at = out.len();
    out.push(0);
    f(out)?;
    let n = out.len() - at - 1;
    if n < 0x80 {
        out[at] = n as u8;
    } else {
        let mut l = Vec::with_capacity(5);
        put_varint(&mut l, n as u64);
        out.splice(at..at + 1, l);
    }
    Ok(())
}

/// Encode an object's JSON as the message stored for it. `kind`,
/// `apiVersion` and the top-level `metadata.resourceVersion` are not
/// encoded (the envelope's and the log's); unknown keys are dropped.
pub fn encode(m: u16, v: &Value) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(512);
    encode_msg(m, Some(v), &mut out, true)?;
    Ok(out)
}

fn num_i64(v: &Value, at: &str) -> Result<i64, String> {
    v.as_i64()
        .or_else(|| v.as_u64().map(|u| u as i64))
        .or_else(|| v.as_f64().filter(|f| f.fract() == 0.0).map(|f| f as i64))
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .ok_or_else(|| format!("{at}: expected an integer"))
}

/// A scalar (or message body) of `ty`; `None` is the Go zero value.
fn encode_scalar(
    ty: Ty,
    num: u32,
    v: Option<&Value>,
    out: &mut Vec<u8>,
    at: &str,
) -> Result<(), String> {
    match ty {
        Ty::Str => {
            let s: std::borrow::Cow<str> = match v {
                None => "".into(),
                Some(Value::String(s)) => s.as_str().into(),
                Some(other) => other.to_string().into(),
            };
            put_key(out, num, 2);
            put_varint(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        Ty::Bool => {
            let b = match v {
                None => false,
                Some(v) => v.as_bool().ok_or_else(|| format!("{at}: expected bool"))?,
            };
            put_key(out, num, 0);
            out.push(b as u8);
        }
        Ty::I32 => {
            let n = match v {
                None => 0,
                Some(v) => num_i64(v, at)? as i32,
            };
            put_key(out, num, 0);
            put_varint(out, n as i64 as u64);
        }
        Ty::I64 => {
            let n = match v {
                None => 0,
                Some(v) => num_i64(v, at)?,
            };
            put_key(out, num, 0);
            put_varint(out, n as u64);
        }
        Ty::F64 => {
            let n = match v {
                None => 0.0,
                Some(v) => v.as_f64().ok_or_else(|| format!("{at}: expected number"))?,
            };
            put_key(out, num, 1);
            out.extend_from_slice(&n.to_bits().to_le_bytes());
        }
        Ty::Bytes => {
            let Some(v) = v else { return Ok(()) }; // nil
            let s = v
                .as_str()
                .ok_or_else(|| format!("{at}: expected base64 string"))?;
            let b = base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(|e| format!("{at}: {e}"))?;
            put_key(out, num, 2);
            put_varint(out, b.len() as u64);
            out.extend_from_slice(&b);
        }
        Ty::Msg(m) => put_len(out, num, |out| encode_msg(m, v, out, false))?,
    }
    Ok(())
}

/// A message body for `v` (`None`: the zero struct).
fn encode_msg(mi: u16, v: Option<&Value>, out: &mut Vec<u8>, root: bool) -> Result<(), String> {
    let m = &MSGS[mi as usize];
    if m.special != Special::None {
        return encode_special(m, v, out);
    }
    let obj = match v {
        None => None,
        Some(Value::Object(o)) => Some(o),
        Some(_) => return Err(format!("{}: expected object", short(m.name))),
    };
    for f in m.fields {
        let jv = if f.inline {
            v
        } else {
            obj.and_then(|o| o.get(f.json)).filter(|v| !v.is_null())
        };
        match f.card {
            Card::Value => {
                if root && f.json == "metadata" {
                    put_len(out, f.num, |out| encode_meta(f, jv, out))?;
                } else {
                    encode_scalar(f.ty, f.num, jv, out, f.json)?;
                }
            }
            Card::Ptr => {
                if let Some(jv) = jv {
                    encode_scalar(f.ty, f.num, Some(jv), out, f.json)?;
                }
            }
            Card::Rep => {
                let Some(jv) = jv else { continue };
                let items = jv
                    .as_array()
                    .ok_or_else(|| format!("{}.{}: expected array", short(m.name), f.json))?;
                for it in items {
                    // A null element is the zero element, as Go decodes it.
                    let it = Some(it).filter(|v| !v.is_null());
                    encode_scalar(f.ty, f.num, it, out, f.json)?;
                }
            }
            Card::Map => {
                let Some(jv) = jv else { continue };
                let entries = jv
                    .as_object()
                    .ok_or_else(|| format!("{}.{}: expected map", short(m.name), f.json))?;
                // serde_json's map is ordered by key, bytewise: Go's sort.
                for (k, mv) in entries {
                    let mv = Some(mv).filter(|v| !v.is_null());
                    put_len(out, f.num, |out| {
                        encode_scalar(Ty::Str, 1, Some(&Value::String(k.clone())), out, k)?;
                        encode_scalar(f.ty, 2, mv, out, k)
                    })?;
                }
            }
        }
    }
    Ok(())
}

/// The top-level `ObjectMeta`, without its `resourceVersion` (field 6).
fn encode_meta(f: &Field, v: Option<&Value>, out: &mut Vec<u8>) -> Result<(), String> {
    let Ty::Msg(mi) = f.ty else {
        return Err("metadata is not a message".into());
    };
    match v {
        Some(Value::Object(o)) if o.contains_key("resourceVersion") => {
            let mut o = o.clone();
            o.remove("resourceVersion");
            encode_msg(mi, Some(&Value::Object(o)), out, false)
        }
        _ => encode_msg(mi, v, out, false),
    }
}

fn short(name: &str) -> &str {
    name.rsplit('.').next().unwrap_or(name)
}

fn encode_special(m: &Msg, v: Option<&Value>, out: &mut Vec<u8>) -> Result<(), String> {
    match m.special {
        Special::Time | Special::MicroTime => {
            let Some(v) = v else { return Ok(()) }; // the zero time: empty
            let s = v.as_str().ok_or("Time: expected string")?;
            let (secs, nanos) =
                crate::proto::parse_rfc3339(s).ok_or_else(|| format!("bad time {s:?}"))?;
            // Go writes no fraction for a Time (its JSON has none, and a
            // protobuf client's would be lost on the next JSON write) and
            // microseconds for a MicroTime (`time_proto.go`).
            let nanos = if m.special == Special::Time {
                0
            } else {
                nanos - nanos % 1000
            };
            put_key(out, 1, 0);
            put_varint(out, secs as u64);
            put_key(out, 2, 0);
            put_varint(out, nanos as i64 as u64);
        }
        Special::Quantity => {
            let n;
            let s = match v {
                None => "0",
                Some(Value::String(s)) => s.as_str(),
                Some(Value::Number(x)) => {
                    n = x.to_string();
                    n.as_str()
                }
                Some(_) => return Err("Quantity: expected string".into()),
            };
            let s = quantity::canonical(s)?;
            put_key(out, 1, 2);
            put_varint(out, s.len() as u64);
            out.extend_from_slice(s.as_bytes());
        }
        Special::IntOrString => {
            let (ty, iv, sv) = match v {
                None => (0, 0, ""),
                Some(Value::Number(n)) => (0, n.as_i64().unwrap_or(0), ""),
                Some(Value::String(s)) => (1, 0, s.as_str()),
                Some(_) => return Err("IntOrString: expected number or string".into()),
            };
            put_key(out, 1, 0);
            put_varint(out, ty);
            put_key(out, 2, 0);
            put_varint(out, iv as i32 as i64 as u64);
            put_key(out, 3, 2);
            put_varint(out, sv.len() as u64);
            out.extend_from_slice(sv.as_bytes());
        }
        Special::Raw => {
            let Some(v) = v else { return Ok(()) }; // nil
            let raw = serde_json::to_vec(v).map_err(|e| e.to_string())?;
            put_key(out, 1, 2);
            put_varint(out, raw.len() as u64);
            out.extend_from_slice(&raw);
        }
        Special::None => unreachable!(),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
