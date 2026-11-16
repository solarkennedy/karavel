//! A `Quantity` in the form Go writes it.
//!
//! The apiserver parses every quantity it is given and stores what the
//! parsed value prints, so `0.1` is stored as `100m`, `1000` as `1k` and
//! `0.5Gi` as `512Mi`. This follows `ParseQuantity` and
//! `CanonicalizeBytes` of `k8s.io/apimachinery/pkg/api/resource`,
//! including what is odd about them: a quantity Go judges already
//! canonical keeps its text, sign, leading zeros and all (`+1`, `01`,
//! `1E3`); anything smaller than a nano rounds up to one; a binary
//! quantity is capped at 2^63-1; `1000E` loses its suffix. Checked
//! against Go on `fixtures/quantities.json` (`hack/protogen/gen.sh`).
//!
//! One difference: Go reads a JSON number as its text (`1e3` stays), and
//! here it arrives as the number (`1k`).

use std::borrow::Cow;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Format {
    DecimalSi,
    BinarySi,
    DecimalExponent,
}

const WRONG: &str = "quantities must match the regular expression \
     '^([+-]?[0-9.]+)([eEinumkKMGTP]*[-+]?[0-9]*)$'";
const SUFFIX: &str = "unable to parse quantity's suffix";
const NUMERIC: &str = "unable to parse numeric part of quantity";

const MAX: u128 = i64::MAX as u128;

/// The canonical form of `s`, borrowed when `s` already is. An error is
/// one the apiserver answers 400 for.
pub fn canonical(s: &str) -> Result<Cow<'_, str>, &'static str> {
    let s = s.trim();
    if s.is_empty() {
        return Err(WRONG);
    }
    if s == "0" {
        return Ok(Cow::Borrowed(s));
    }
    let b = s.as_bytes();
    let digit = |i: usize| i < b.len() && b[i].is_ascii_digit();
    let mut pos = 0;
    let positive = b[0] != b'-';
    if b[0] == b'-' || b[0] == b'+' {
        pos = 1;
    }
    let value_start = pos;
    while pos < b.len() && b[pos] == b'0' {
        pos += 1;
    }
    let num_start = pos;
    while digit(pos) {
        pos += 1;
    }
    // Without its leading zeros; empty stands for "0".
    let num = &b[num_start..pos];
    let mut denom: &[u8] = b"";
    if pos < b.len() && b[pos] == b'.' {
        pos += 1;
        let d = pos;
        while digit(pos) {
            pos += 1;
        }
        denom = &b[d..pos];
    }
    let value = &b[value_start..pos];
    let suffix_start = pos;
    while pos < b.len() && b"eEinumkKMGTP".contains(&b[pos]) {
        pos += 1;
    }
    if pos < b.len() && (b[pos] == b'-' || b[pos] == b'+') {
        pos += 1;
    }
    while digit(pos) {
        pos += 1;
    }
    if pos != b.len() {
        return Err(WRONG);
    }
    let suffix = &s[suffix_start..];
    let (exponent, mut format): (i32, Format) = match suffix {
        "n" => (-9, Format::DecimalSi),
        "u" => (-6, Format::DecimalSi),
        "m" => (-3, Format::DecimalSi),
        "" => (0, Format::DecimalSi),
        "k" => (3, Format::DecimalSi),
        "M" => (6, Format::DecimalSi),
        "G" => (9, Format::DecimalSi),
        "T" => (12, Format::DecimalSi),
        "P" => (15, Format::DecimalSi),
        "E" => (18, Format::DecimalSi),
        "Ki" => (10, Format::BinarySi),
        "Mi" => (20, Format::BinarySi),
        "Gi" => (30, Format::BinarySi),
        "Ti" => (40, Format::BinarySi),
        "Pi" => (50, Format::BinarySi),
        "Ei" => (60, Format::BinarySi),
        _ if suffix.len() > 1 && (b[suffix_start] | 0x20) == b'e' => {
            // Go parses 64 bits and keeps 32.
            let e: i64 = suffix[1..].parse().map_err(|_| SUFFIX)?;
            (e as i32, Format::DecimalExponent)
        }
        _ => return Err(SUFFIX),
    };

    // Go's int64 path, which is where a quantity keeps its text.
    let num_len = num.len().max(1);
    if format == Format::BinarySi {
        if denom.is_empty() && 14 - num_len as i32 - 3 * (exponent / 10) >= 0 {
            // At most 11 digits, by the test above.
            let v = num.iter().fold(0u64, |v, d| v * 10 + (d - b'0') as u64);
            if v & 7 != 0 {
                return Ok(Cow::Borrowed(s));
            }
        }
    } else if num_len + denom.len() <= 18 {
        let scale = exponent as i64 - denom.len() as i64;
        let zeros = denom.iter().rev().chain(num.iter().rev()).take(3);
        let thousand = num_len + denom.len() >= 3 && zeros.clone().all(|&d| d == b'0');
        if scale >= -9 && scale % 3 == 0 && !thousand && !num.is_empty() {
            return Ok(Cow::Borrowed(s));
        }
    }

    // The value as digits (most significant first) times 10^-scale.
    let mut digits: Vec<u8> = value
        .iter()
        .filter(|&&c| c != b'.')
        .map(|c| c - b'0')
        .collect();
    if digits.is_empty() {
        // Go reaches its big decimal with nothing to parse only where
        // the int64 path does not take the quantity first ("Pi").
        let int64_path = match format {
            Format::BinarySi => 14 - 1 - 3 * (exponent / 10) >= 0,
            _ => exponent as i64 - denom.len() as i64 >= -9,
        };
        if !int64_path {
            return Err(NUMERIC);
        }
        return Ok(Cow::Borrowed("0"));
    }
    let mut scale = denom.len() as i64;
    if format == Format::BinarySi {
        for _ in 0..exponent / 10 {
            let mut carry = 0u32;
            for d in digits.iter_mut().rev() {
                let x = *d as u32 * 1024 + carry;
                *d = (x % 10) as u8;
                carry = x / 10;
            }
            while carry > 0 {
                digits.insert(0, (carry % 10) as u8);
                carry /= 10;
            }
        }
    } else {
        scale -= exponent as i64;
    }
    let lead = digits.iter().take_while(|&&d| d == 0).count();
    digits.drain(..lead);
    if digits.is_empty() {
        return Ok(Cow::Borrowed("0"));
    }

    // Nothing below a nano, and what is cut rounds away from zero.
    if scale > 9 {
        let cut = (scale - 9).min(digits.len() as i64) as usize;
        let keep = digits.len() - cut;
        let up = digits[keep..].iter().any(|&d| d != 0);
        digits.truncate(keep);
        if up {
            let mut i = digits.len();
            loop {
                if i == 0 {
                    digits.insert(0, 1);
                    break;
                }
                i -= 1;
                if digits[i] == 9 {
                    digits[i] = 0;
                } else {
                    digits[i] += 1;
                    break;
                }
            }
        }
        scale = 9;
    }

    let mut out = String::with_capacity(digits.len() + 6);
    if !positive {
        out.push('-');
    }
    if format == Format::BinarySi {
        // scale is 0..=9 here: a binary quantity has no negative exponent.
        let int_len = digits.len().saturating_sub(scale as usize);
        let fraction = digits[int_len..].iter().any(|&d| d != 0);
        let mut int = if int_len > 19 {
            u128::MAX
        } else {
            digits[..int_len]
                .iter()
                .fold(0u128, |v, &d| v * 10 + d as u128)
        };
        let whole = if int > MAX || (int == MAX && fraction) {
            int = MAX;
            true
        } else {
            !fraction
        };
        if int >= 1024 && whole {
            let mut times = 0;
            while int >= 1024 && int % 1024 == 0 {
                int /= 1024;
                times += 1;
            }
            out.push_str(&int.to_string());
            out.push_str(["", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei"][times]);
            return Ok(Cow::Owned(out));
        }
        // Under 1024, or not a whole number: shown as a decimal.
        format = Format::DecimalSi;
    }
    let trailing = digits.iter().rev().take_while(|&&d| d == 0).count();
    digits.truncate(digits.len() - trailing);
    let mut exponent = trailing as i64 - scale;
    let pad = exponent.rem_euclid(3);
    exponent -= pad;
    out.extend(digits.iter().map(|&d| (b'0' + d) as char));
    out.extend(std::iter::repeat_n('0', pad as usize));
    match format {
        Format::DecimalExponent => {
            if exponent != 0 {
                out.push('e');
                out.push_str(&(exponent as i32).to_string());
            }
        }
        // A power Go has no letter for gets none (`1000E` is `1`).
        _ => out.push_str(match exponent {
            -9 => "n",
            -6 => "u",
            -3 => "m",
            3 => "k",
            6 => "M",
            9 => "G",
            12 => "T",
            15 => "P",
            18 => "E",
            _ => "",
        }),
    }
    Ok(Cow::Owned(out))
}

#[cfg(test)]
mod tests {
    use super::canonical;
    use serde_json::Value;

    /// Every case of `fixtures/quantities.json`: what Go writes for the
    /// quantity, or that Go refuses it.
    #[test]
    fn a_quantity_is_written_as_go_writes_it() {
        let cases: Vec<(String, Option<String>)> =
            serde_json::from_str(include_str!("fixtures/quantities.json")).unwrap();
        assert!(cases.len() > 2000, "{}", cases.len());
        let mut wrong = Vec::new();
        for (input, go) in &cases {
            let ours = canonical(input).ok().map(|c| c.into_owned());
            if &ours != go {
                wrong.push(format!("{input:?}: ours {ours:?}, go {go:?}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {}:\n{}",
            wrong.len(),
            cases.len(),
            wrong[..wrong.len().min(40)].join("\n")
        );
    }

    /// What Go wrote, Go keeps: the canonical form of a canonical form
    /// is itself, so a read-modify-write changes nothing.
    #[test]
    fn a_canonical_quantity_stays() {
        let cases: Vec<(String, Option<String>)> =
            serde_json::from_str(include_str!("fixtures/quantities.json")).unwrap();
        for (_, go) in cases {
            let Some(go) = go else { continue };
            assert_eq!(canonical(&go).unwrap(), go, "{go}");
        }
    }

    #[test]
    fn a_quantity_in_an_object_is_canonical_on_the_wire() {
        let pod = serde_json::json!({"apiVersion": "v1", "kind": "Pod",
            "metadata": {"name": "p"},
            "spec": {"containers": [{"name": "c", "resources": {
                "requests": {"cpu": 0.1, "memory": "0.5Gi"},
                "limits": {"cpu": "1000", "memory": "1Gi"}}}]}});
        let m = crate::k8s_static::root("v1", "Pod").unwrap();
        let bytes = crate::k8s_static::encode(m, &pod).unwrap();
        let v: Value = crate::k8s_static::decode(m, &bytes).unwrap();
        let r = &v["spec"]["containers"][0]["resources"];
        assert_eq!(r["requests"]["cpu"], "100m");
        assert_eq!(r["requests"]["memory"], "512Mi");
        assert_eq!(r["limits"]["cpu"], "1k");
        assert_eq!(r["limits"]["memory"], "1Gi");
        let mut bad = pod.clone();
        bad["spec"]["containers"][0]["resources"]["limits"]["cpu"] = "1 core".into();
        let e = crate::k8s_static::encode(m, &bad).unwrap_err();
        assert!(e.contains("quantities must match"), "{e}");
    }
}
