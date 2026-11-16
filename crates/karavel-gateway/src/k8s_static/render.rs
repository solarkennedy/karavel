//! Stored bytes straight to JSON text, for readers (`Obj::json`: every
//! JSON watch event and list item), without building a `serde_json::Value`
//! first. The same rules as [`super::decode`], which the tests hold it to;
//! keys come in Go's field order, as the apiserver writes them, rather than
//! sorted.

use super::*;
use std::io::Write as _;

/// The object's JSON with `apiVersion`, `kind` and, when given,
/// `metadata.resourceVersion` set.
pub fn render(
    m: u16,
    api_version: &str,
    kind: &str,
    b: &[u8],
    rv: Option<u64>,
) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(b.len() * 2 + 64);
    out.extend_from_slice(b"{\"apiVersion\":");
    string(&mut out, api_version);
    out.extend_from_slice(b",\"kind\":");
    string(&mut out, kind);
    let rv = rv.map(|r| r.to_string());
    let mut first = false;
    fields(m, b, &mut out, &mut first, rv.as_deref(), true)?;
    out.push(b'}');
    Ok(out)
}

fn string(out: &mut Vec<u8>, s: &str) {
    serde_json::to_writer(&mut *out, s).expect("write to Vec");
}

fn key(out: &mut Vec<u8>, first: &mut bool, k: &str) {
    if !*first {
        out.push(b',');
    }
    *first = false;
    string(out, k);
    out.push(b':');
}

/// One message as a JSON value; returns whether the Go value is zero.
fn message(m: u16, b: &[u8], out: &mut Vec<u8>) -> Result<bool, String> {
    let msg = &MSGS[m as usize];
    if msg.special != Special::None {
        return special(msg, b, out);
    }
    out.push(b'{');
    let mut first = true;
    let z = fields(m, b, out, &mut first, None, false)?;
    out.push(b'}');
    Ok(z)
}

/// The fields of message `m` into an object already open. `rv` replaces
/// the top-level ObjectMeta's resourceVersion.
fn fields(
    m: u16,
    b: &[u8],
    out: &mut Vec<u8>,
    first: &mut bool,
    rv: Option<&str>,
    root: bool,
) -> Result<bool, String> {
    let msg = &MSGS[m as usize];
    let mut occ: Occ = Vec::with_capacity(msg.fields.len());
    let mut i = 0;
    while i < b.len() {
        let (num, w) = next(b, &mut i)?;
        if let Some(&j) = msg.by_num.get(num as usize) {
            if j != 255 {
                occ.push((j, w));
            }
        }
    }
    if !occ.windows(2).all(|p| p[0].0 <= p[1].0) {
        occ.sort_by_key(|o| o.0);
    }
    let mut all_zero = true;
    let mut k = 0;
    for (j, f) in msg.fields.iter().enumerate() {
        let start = k;
        while k < occ.len() && occ[k].0 as usize == j {
            k += 1;
        }
        let group = &occ[start..k];
        if root && f.json == "metadata" {
            let Ty::Msg(mm) = f.ty else { unreachable!() };
            key(out, first, "metadata");
            out.push(b'{');
            let mut mf = true;
            let cat;
            let body: &[u8] = match group {
                [] => &[],
                [(_, w)] => as_len(*w)?,
                _ => {
                    let mut c = Vec::new();
                    for (_, w) in group {
                        c.extend_from_slice(as_len(*w)?);
                    }
                    cat = c;
                    &cat
                }
            };
            meta_fields(mm, body, out, &mut mf, rv)?;
            out.push(b'}');
            all_zero = false;
            continue;
        }
        all_zero &= field(f, group, out, first)?;
    }
    Ok(all_zero)
}

/// ObjectMeta's fields with field 6 (resourceVersion) given.
fn meta_fields(
    m: u16,
    b: &[u8],
    out: &mut Vec<u8>,
    first: &mut bool,
    rv: Option<&str>,
) -> Result<(), String> {
    let Some(rv) = rv else {
        fields(m, b, out, first, None, false)?;
        return Ok(());
    };
    // Drop any stored field 6 and render the rest, then the version.
    let mut stripped = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        let at = i;
        let (num, _) = next(b, &mut i)?;
        if num != 6 {
            stripped.extend_from_slice(&b[at..i]);
        }
    }
    fields(m, &stripped, out, first, None, false)?;
    key(out, first, "resourceVersion");
    string(out, rv);
    Ok(())
}

/// One field into the open object; returns whether its Go value is zero.
fn field(
    f: &Field,
    group: &[(u8, Wire)],
    out: &mut Vec<u8>,
    first: &mut bool,
) -> Result<bool, String> {
    let mark = (out.len(), *first);
    if f.inline {
        // The embed's fields are the parent's.
        let Ty::Msg(m) = f.ty else { unreachable!() };
        let body = concat(group)?;
        return fields(m, &body, out, first, None, false);
    }
    match f.card {
        Card::Value | Card::Ptr => {
            if group.is_empty() && (f.card == Card::Ptr || f.ty == Ty::Bytes) {
                if f.omit == Omit::No {
                    key(out, first, f.json);
                    out.extend_from_slice(b"null");
                }
                return Ok(true);
            }
            key(out, first, f.json);
            let z = if let Ty::Msg(m) = f.ty {
                message(m, &concat(group)?, out)?
            } else {
                match group.last() {
                    Some((_, w)) => scalar_out(f.ty, *w, out)?,
                    None => zero_out(f.ty, out),
                }
            };
            if f.card == Card::Value {
                let drop = match f.omit {
                    Omit::No => false,
                    Omit::Empty => z && !matches!(f.ty, Ty::Msg(_)),
                    Omit::Zero => z,
                };
                if drop {
                    out.truncate(mark.0);
                    *first = mark.1;
                }
                return Ok(z);
            }
            Ok(false)
        }
        Card::Rep => {
            if group.is_empty() {
                if f.omit == Omit::No {
                    key(out, first, f.json);
                    out.extend_from_slice(b"null");
                }
                return Ok(true);
            }
            key(out, first, f.json);
            out.push(b'[');
            let mut n = 0;
            for (_, w) in group {
                match (f.ty, w) {
                    (Ty::I32 | Ty::I64 | Ty::Bool, Wire::Len(s)) => {
                        let mut i = 0;
                        while i < s.len() {
                            if n > 0 {
                                out.push(b',');
                            }
                            scalar_out(f.ty, Wire::Varint(varint(s, &mut i)?), out)?;
                            n += 1;
                        }
                    }
                    _ => {
                        if n > 0 {
                            out.push(b',');
                        }
                        scalar_out(f.ty, *w, out)?;
                        n += 1;
                    }
                }
            }
            out.push(b']');
            Ok(false)
        }
        Card::Map => {
            if group.is_empty() {
                if f.omit == Omit::No {
                    key(out, first, f.json);
                    out.extend_from_slice(b"null");
                }
                return Ok(true);
            }
            // Go writes map keys sorted, and a repeated key is the last.
            let mut entries: Vec<(&str, Option<Wire>)> = Vec::with_capacity(group.len());
            for (_, w) in group {
                let e = as_len(*w)?;
                let (mut k, mut v) = ("", None);
                let mut i = 0;
                while i < e.len() {
                    match next(e, &mut i)? {
                        (1, w) => k = std::str::from_utf8(as_len(w)?).map_err(|e| e.to_string())?,
                        (2, w) => v = Some(w),
                        _ => {}
                    }
                }
                entries.push((k, v));
            }
            entries.sort_by(|a, b| a.0.cmp(b.0)); // stable: a repeat stays after
            key(out, first, f.json);
            out.push(b'{');
            let mut mf = true;
            for (idx, (k, v)) in entries.iter().enumerate() {
                if entries.get(idx + 1).is_some_and(|n| n.0 == *k) {
                    continue;
                }
                self::key(out, &mut mf, k);
                match v {
                    Some(w) => {
                        scalar_out(f.ty, *w, out)?;
                    }
                    None => {
                        zero_out(f.ty, out);
                    }
                }
            }
            out.push(b'}');
            Ok(false)
        }
    }
}

fn concat<'a>(group: &[(u8, Wire<'a>)]) -> Result<std::borrow::Cow<'a, [u8]>, String> {
    Ok(match group {
        [] => std::borrow::Cow::Borrowed(&[]),
        [(_, w)] => std::borrow::Cow::Borrowed(as_len(*w)?),
        _ => {
            let mut c = Vec::new();
            for (_, w) in group {
                c.extend_from_slice(as_len(*w)?);
            }
            std::borrow::Cow::Owned(c)
        }
    })
}

/// A scalar or message from one occurrence; whether it is zero.
fn scalar_out(ty: Ty, w: Wire, out: &mut Vec<u8>) -> Result<bool, String> {
    Ok(match ty {
        Ty::Str => {
            let s = std::str::from_utf8(as_len(w)?).map_err(|e| e.to_string())?;
            string(out, s);
            s.is_empty()
        }
        Ty::Bool => {
            let v = as_u64(w)? != 0;
            out.extend_from_slice(if v { b"true" } else { b"false" });
            !v
        }
        Ty::I32 => {
            let v = as_u64(w)? as i32;
            write!(out, "{v}").unwrap();
            v == 0
        }
        Ty::I64 => {
            let v = as_u64(w)? as i64;
            write!(out, "{v}").unwrap();
            v == 0
        }
        Ty::F64 => {
            let v = f64::from_bits(as_u64(w)?);
            serde_json::to_writer(&mut *out, &v).map_err(|e| e.to_string())?;
            v == 0.0
        }
        Ty::Bytes => {
            let s = as_len(w)?;
            out.push(b'"');
            out.extend_from_slice(
                base64::engine::general_purpose::STANDARD
                    .encode(s)
                    .as_bytes(),
            );
            out.push(b'"');
            s.is_empty()
        }
        Ty::Msg(m) => message(m, as_len(w)?, out)?,
    })
}

fn zero_out(ty: Ty, out: &mut Vec<u8>) -> bool {
    match ty {
        Ty::Str => out.extend_from_slice(b"\"\""),
        Ty::Bool => out.extend_from_slice(b"false"),
        Ty::I32 | Ty::I64 => out.push(b'0'),
        Ty::F64 => out.extend_from_slice(b"0.0"),
        Ty::Bytes => out.extend_from_slice(b"null"),
        Ty::Msg(m) => {
            message(m, &[], out).expect("an empty message decodes");
        }
    }
    true
}

fn special(m: &Msg, b: &[u8], out: &mut Vec<u8>) -> Result<bool, String> {
    if m.special == Special::Raw {
        let mut raw = None;
        let mut i = 0;
        while i < b.len() {
            if let (1, w) = next(b, &mut i)? {
                raw = Some(as_len(w)?);
            }
        }
        return Ok(match raw {
            None => {
                out.extend_from_slice(b"null");
                true
            }
            Some(r) if serde_json::from_slice::<serde::de::IgnoredAny>(r).is_ok() => {
                out.extend_from_slice(r);
                false
            }
            Some(_) => {
                out.extend_from_slice(b"null");
                false
            }
        });
    }
    // The rest are small: through the Value form.
    let (v, z) = decode_special(m, b)?;
    serde_json::to_writer(&mut *out, &v).map_err(|e| e.to_string())?;
    Ok(z)
}
