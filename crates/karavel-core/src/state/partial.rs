//! Partial protobuf decode for index keys (ARCHITECTURE.md §4 "The applier
//! extracts index keys itself"): walks only the fields the indexes need
//! (name, namespace, labels, `spec.nodeName`, the owner reference) and
//! skips everything else, so a 10 KB pod costs a few hundred nanoseconds
//! rather than a full decode. Borrows from the input; allocates nothing.

use bytes::Buf;
use prost::encoding::{decode_key, decode_varint, WireType};

#[derive(Debug, Default)]
pub struct Partial<'a> {
    pub name: &'a str,
    pub namespace: &'a str,
    pub labels: Vec<(&'a str, &'a str)>,
    pub node_name: &'a str,
    pub owner_uid: &'a str,
    pub deletion_timestamp: bool,
    /// Pod: `status.phase == "Running"`. Node: a `Ready` condition with
    /// status `True`. False for other layouts.
    pub ready: bool,
}

#[derive(Debug)]
pub struct DecodeError(pub &'static str);

#[inline]
fn take_bytes<'a>(buf: &mut &'a [u8]) -> Result<&'a [u8], DecodeError> {
    let len = decode_varint(buf).map_err(|_| DecodeError("length"))? as usize;
    if len > buf.len() {
        return Err(DecodeError("truncated"));
    }
    let (head, tail) = buf.split_at(len);
    *buf = tail;
    Ok(head)
}

#[inline]
fn take_str<'a>(buf: &mut &'a [u8]) -> Result<&'a str, DecodeError> {
    std::str::from_utf8(take_bytes(buf)?).map_err(|_| DecodeError("utf8"))
}

#[inline]
fn skip(buf: &mut &[u8], wt: WireType) -> Result<(), DecodeError> {
    match wt {
        WireType::Varint => {
            decode_varint(buf).map_err(|_| DecodeError("varint"))?;
        }
        WireType::SixtyFourBit => {
            if buf.len() < 8 {
                return Err(DecodeError("truncated"));
            }
            buf.advance(8);
        }
        WireType::ThirtyTwoBit => {
            if buf.len() < 4 {
                return Err(DecodeError("truncated"));
            }
            buf.advance(4);
        }
        WireType::LengthDelimited => {
            take_bytes(buf)?;
        }
        _ => return Err(DecodeError("group")),
    }
    Ok(())
}

/// Which message layout the bytes have. Pod and Node share ObjectMeta at
/// tag 1 and a spec at tag 2; only the pod spec's `nodeName` (tag 10) is
/// read.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    Pod,
    Node,
    /// Anything with ObjectMeta at tag 1 and nothing else indexed.
    Generic,
    /// Not decoded at all: an empty `Partial`, whatever the bytes are.
    Opaque,
}

pub fn decode<'a>(layout: Layout, mut buf: &'a [u8]) -> Result<Partial<'a>, DecodeError> {
    let mut p = Partial::default();
    if layout == Layout::Opaque {
        return Ok(p);
    }
    while !buf.is_empty() {
        let (tag, wt) = decode_key(&mut buf).map_err(|_| DecodeError("key"))?;
        match (tag, wt) {
            (1, WireType::LengthDelimited) => {
                let mut m = take_bytes(&mut buf)?;
                object_meta(&mut m, &mut p)?;
            }
            (2, WireType::LengthDelimited) if layout == Layout::Pod => {
                let mut s = take_bytes(&mut buf)?;
                while !s.is_empty() {
                    let (t, w) = decode_key(&mut s).map_err(|_| DecodeError("key"))?;
                    if t == 10 && w == WireType::LengthDelimited {
                        p.node_name = take_str(&mut s)?;
                    } else {
                        skip(&mut s, w)?;
                    }
                }
            }
            (3, WireType::LengthDelimited) if layout == Layout::Pod => {
                // PodStatus: 1 = phase.
                let mut s = take_bytes(&mut buf)?;
                while !s.is_empty() {
                    let (t, w) = decode_key(&mut s).map_err(|_| DecodeError("key"))?;
                    if t == 1 && w == WireType::LengthDelimited {
                        p.ready = take_str(&mut s)? == "Running";
                    } else {
                        skip(&mut s, w)?;
                    }
                }
            }
            (3, WireType::LengthDelimited) if layout == Layout::Node => {
                // NodeStatus: 4 = repeated NodeCondition { 1 type, 2 status }.
                let mut s = take_bytes(&mut buf)?;
                while !s.is_empty() {
                    let (t, w) = decode_key(&mut s).map_err(|_| DecodeError("key"))?;
                    if t == 4 && w == WireType::LengthDelimited {
                        let mut c = take_bytes(&mut s)?;
                        let (mut ty, mut st) = ("", "");
                        while !c.is_empty() {
                            let (ct, cw) = decode_key(&mut c).map_err(|_| DecodeError("key"))?;
                            match (ct, cw) {
                                (1, WireType::LengthDelimited) => ty = take_str(&mut c)?,
                                (2, WireType::LengthDelimited) => st = take_str(&mut c)?,
                                (_, cw) => skip(&mut c, cw)?,
                            }
                        }
                        if ty == "Ready" && st == "True" {
                            p.ready = true;
                        }
                    } else {
                        skip(&mut s, w)?;
                    }
                }
            }
            (_, w) => skip(&mut buf, w)?,
        }
    }
    Ok(p)
}

fn object_meta<'a>(buf: &mut &'a [u8], p: &mut Partial<'a>) -> Result<(), DecodeError> {
    while !buf.is_empty() {
        let (tag, wt) = decode_key(buf).map_err(|_| DecodeError("key"))?;
        match (tag, wt) {
            (1, WireType::LengthDelimited) => p.name = take_str(buf)?,
            (3, WireType::LengthDelimited) => p.namespace = take_str(buf)?,
            (9, WireType::LengthDelimited) => {
                take_bytes(buf)?;
                p.deletion_timestamp = true;
            }
            (11, WireType::LengthDelimited) => {
                // map<string,string> entry: 1 key, 2 value.
                let mut e = take_bytes(buf)?;
                let (mut k, mut v) = ("", "");
                while !e.is_empty() {
                    let (t, w) = decode_key(&mut e).map_err(|_| DecodeError("key"))?;
                    match (t, w) {
                        (1, WireType::LengthDelimited) => k = take_str(&mut e)?,
                        (2, WireType::LengthDelimited) => v = take_str(&mut e)?,
                        (_, w) => skip(&mut e, w)?,
                    }
                }
                p.labels.push((k, v));
            }
            (13, WireType::LengthDelimited) => {
                // OwnerReference: 4 = uid.
                let mut o = take_bytes(buf)?;
                while !o.is_empty() {
                    let (t, w) = decode_key(&mut o).map_err(|_| DecodeError("key"))?;
                    if t == 4 && w == WireType::LengthDelimited {
                        p.owner_uid = take_str(&mut o)?;
                    } else {
                        skip(&mut o, w)?;
                    }
                }
            }
            (_, w) => skip(buf, w)?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use karavel_k8s_proto::k8s::io::api::core::v1 as core;
    use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
    use prost::Message;

    #[test]
    fn pod_keys() {
        let pod = core::Pod {
            metadata: Some(meta::ObjectMeta {
                name: Some("p1".into()),
                namespace: Some("default".into()),
                labels: [("app".to_string(), "web".to_string())]
                    .into_iter()
                    .collect(),
                owner_references: vec![meta::OwnerReference {
                    uid: Some("u-1".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            spec: Some(core::PodSpec {
                node_name: Some("n7".into()),
                containers: vec![core::Container {
                    name: Some("c".into()),
                    image: Some("busybox".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }),
            status: Some(core::PodStatus {
                phase: Some("Running".into()),
                ..Default::default()
            }),
        };
        let bytes = pod.encode_to_vec();
        let p = decode(Layout::Pod, &bytes).unwrap();
        assert_eq!(p.name, "p1");
        assert_eq!(p.namespace, "default");
        assert_eq!(p.labels, vec![("app", "web")]);
        assert_eq!(p.node_name, "n7");
        assert_eq!(p.owner_uid, "u-1");
        assert!(!p.deletion_timestamp);
        assert!(p.ready);
        let node = core::Node {
            metadata: Some(meta::ObjectMeta {
                name: Some("n1".into()),
                ..Default::default()
            }),
            status: Some(core::NodeStatus {
                conditions: vec![
                    core::NodeCondition {
                        r#type: Some("MemoryPressure".into()),
                        status: Some("False".into()),
                        ..Default::default()
                    },
                    core::NodeCondition {
                        r#type: Some("Ready".into()),
                        status: Some("True".into()),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }),
            ..Default::default()
        };
        let nb = node.encode_to_vec();
        let n = decode(Layout::Node, &nb).unwrap();
        assert_eq!(n.name, "n1");
        assert!(n.ready);
        assert!(!decode(Layout::Generic, &nb).unwrap().ready);
    }
}
