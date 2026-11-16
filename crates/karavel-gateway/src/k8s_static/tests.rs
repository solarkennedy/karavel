//! The static conversion against Go's own: each `fixtures/<name>.golden.json`
//! holds what Go marshals for `fixtures/in/<name>.json` decoded into the Go
//! type (`hack/protogen fixtures`): the protobuf bytes and the JSON rendered
//! from them.

use super::*;
use base64::Engine;
use std::path::PathBuf;

struct Golden {
    name: String,
    input: Value,
    proto: Vec<u8>,
    json: Value,
}

fn goldens() -> Vec<Golden> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/k8s_static/fixtures");
    let mut out = Vec::new();
    for e in std::fs::read_dir(&dir).unwrap() {
        let p = e.unwrap().path();
        let Some(name) = p
            .file_name()
            .and_then(|n| n.to_str())
            .and_then(|n| n.strip_suffix(".golden.json"))
        else {
            continue;
        };
        let g: Value = serde_json::from_slice(&std::fs::read(&p).unwrap()).unwrap();
        let input: Value = serde_json::from_slice(
            &std::fs::read(dir.join("in").join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        out.push(Golden {
            name: name.to_string(),
            input,
            proto: base64::engine::general_purpose::STANDARD
                .decode(g["proto"].as_str().unwrap())
                .unwrap(),
            json: g["json"].clone(),
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    assert!(out.len() >= 10, "fixtures missing: {}", out.len());
    out
}

fn root_of(v: &Value) -> u16 {
    root(
        v["apiVersion"].as_str().unwrap(),
        v["kind"].as_str().unwrap(),
    )
    .unwrap()
}

/// The first byte where two encodings part, with the field path Go's
/// bytes have there, for a readable failure.
fn first_difference(a: &[u8], b: &[u8]) -> Option<usize> {
    (0..a.len().max(b.len())).find(|&i| a.get(i) != b.get(i))
}

#[test]
fn every_store_kind_has_a_table() {
    for k in crate::store::KINDS {
        if k.kind == "Opaque" {
            continue;
        }
        assert!(
            root(k.api_version, k.kind).is_some(),
            "{} {}",
            k.api_version,
            k.kind
        );
    }
}

#[test]
fn encoding_is_the_bytes_go_writes() {
    for g in goldens() {
        let ours = encode(root_of(&g.input), &g.input).unwrap();
        if ours != g.proto {
            let i = first_difference(&ours, &g.proto).unwrap();
            panic!(
                "{}: bytes differ at {i} of {}/{}:\n ours {:02x?}\n go   {:02x?}",
                g.name,
                ours.len(),
                g.proto.len(),
                &ours[i.saturating_sub(8)..(i + 24).min(ours.len())],
                &g.proto[i.saturating_sub(8)..(i + 24).min(g.proto.len())],
            );
        }
    }
}

#[test]
fn decoding_renders_the_json_go_renders() {
    for g in goldens() {
        let mut ours = decode(root_of(&g.input), &g.proto).unwrap();
        ours["apiVersion"] = g.input["apiVersion"].clone();
        ours["kind"] = g.input["kind"].clone();
        assert_eq!(ours, g.json, "{}:\n ours {ours}\n go   {}", g.name, g.json);
    }
}

/// What is rendered encodes back to the same bytes: a read-modify-write
/// that changes nothing writes nothing new.
#[test]
fn rendered_json_encodes_to_the_same_bytes() {
    for g in goldens() {
        let m = root_of(&g.input);
        let back = encode(m, &decode(m, &g.proto).unwrap()).unwrap();
        // A Time's fraction is not rendered, so a time written with one
        // comes back without it; compare from the second pass.
        let again = encode(m, &decode(m, &back).unwrap()).unwrap();
        assert_eq!(back, again, "{}", g.name);
    }
}

/// A second `ObjectMeta` after the message (`proto::with_rv`) merges into
/// the first, as protobuf decoding does.
#[test]
fn a_repeated_embedded_message_merges() {
    let pod = serde_json::json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "namespace": "ns", "labels": {"a": "b"}}});
    let m = root("v1", "Pod").unwrap();
    let bytes = crate::proto::with_rv(&encode(m, &pod).unwrap(), 42);
    let v = decode(m, &bytes).unwrap();
    assert_eq!(v["metadata"]["resourceVersion"], "42");
    assert_eq!(v["metadata"]["name"], "p");
    assert_eq!(v["metadata"]["labels"]["a"], "b");
}

#[test]
fn the_top_level_resource_version_is_not_encoded() {
    let pod = serde_json::json!({"apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": "p", "resourceVersion": "9"}});
    let m = root("v1", "Pod").unwrap();
    let v = decode(m, &encode(m, &pod).unwrap()).unwrap();
    assert!(v["metadata"].get("resourceVersion").is_none(), "{v}");
}

/// Fields this table does not know (a newer client's) are skipped.
#[test]
fn unknown_fields_are_skipped() {
    let m = root("v1", "Pod").unwrap();
    let mut b = encode(m, &serde_json::json!({"metadata": {"name": "p"}})).unwrap();
    // field 99, varint; field 98, bytes; field 97, fixed32; field 96, fixed64
    b.extend_from_slice(&[0x98, 0x06, 0x05]);
    b.extend_from_slice(&[0x92, 0x06, 0x02, b'h', b'i']);
    b.extend_from_slice(&[0x8d, 0x06, 1, 2, 3, 4]);
    b.extend_from_slice(&[0x81, 0x06, 1, 2, 3, 4, 5, 6, 7, 8]);
    let v = decode(m, &b).unwrap();
    assert_eq!(v["metadata"]["name"], "p");
}

#[test]
fn truncated_input_is_an_error_not_a_panic() {
    let g = goldens();
    let pod = g.iter().find(|g| g.name == "pod-rich").unwrap();
    let m = root("v1", "Pod").unwrap();
    for n in 0..pod.proto.len() {
        let _ = decode(m, &pod.proto[..n]);
    }
}

/// The text renderer says what the `Value` decoder says, with the version
/// set, for stored bytes and for bytes carrying a version of their own.
#[test]
fn rendered_text_is_the_decoded_json() {
    for g in goldens() {
        let (av, kd) = (
            g.input["apiVersion"].as_str().unwrap(),
            g.input["kind"].as_str().unwrap(),
        );
        let m = root(av, kd).unwrap();
        let mut want = decode(m, &g.proto).unwrap();
        want["apiVersion"] = av.into();
        want["kind"] = kd.into();
        let plain: Value =
            serde_json::from_slice(&render(m, av, kd, &g.proto, None).unwrap()).unwrap();
        assert_eq!(plain, want, "{}", g.name);
        want["metadata"]["resourceVersion"] = "123".into();
        let text = render(m, av, kd, &crate::proto::with_rv(&g.proto, 9), Some(123)).unwrap();
        let versioned: Value = serde_json::from_slice(&text).unwrap();
        assert_eq!(versioned, want, "{}", g.name);
    }
}
