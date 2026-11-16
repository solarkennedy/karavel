//! Kubernetes resource quantities, the subset nodes and pods carry.

/// The number a quantity stands for: "1k" is 1000, "100m" 0.1, "1Ki"
/// 1024, "12e6" twelve million.
fn number(s: &str) -> Option<f64> {
    let s = s.trim();
    let suffixes: [(&str, f64); 16] = [
        ("Ei", (1u64 << 60) as f64),
        ("Pi", (1u64 << 50) as f64),
        ("Ti", (1u64 << 40) as f64),
        ("Gi", (1u64 << 30) as f64),
        ("Mi", (1u64 << 20) as f64),
        ("Ki", 1024.0),
        ("E", 1e18),
        ("P", 1e15),
        ("T", 1e12),
        ("G", 1e9),
        ("M", 1e6),
        ("k", 1e3),
        ("m", 1e-3),
        ("u", 1e-6),
        ("n", 1e-9),
        ("", 1.0),
    ];
    for (suf, mul) in suffixes {
        if let Some(n) = s.strip_suffix(suf) {
            return Some(n.parse::<f64>().ok()? * mul);
        }
    }
    None
}

/// Parse a CPU quantity to millicores: "4" → 4000, "100m" → 100,
/// "0.5" → 500, "1k" → 1,000,000 (how the apiserver writes 1000 CPUs).
pub fn cpu_milli(s: &str) -> Option<i64> {
    if let Some(m) = s.trim().strip_suffix('m') {
        if let Ok(m) = m.parse::<i64>() {
            return Some(m);
        }
    }
    // A fraction of a millicore counts as one, as it does upstream.
    Some((number(s)? * 1000.0 - 1e-6).ceil() as i64)
}

/// Parse a memory quantity to bytes: "500Mi", "32Gi", "1Ti", "1k", "1000",
/// "12e6". A fraction of a byte ("1m") rounds up to one.
pub fn bytes(s: &str) -> Option<i64> {
    Some((number(s)? - 1e-6).ceil() as i64)
}

/// Parse a plain count such as pods: "110" or "1M" (kwok's default) or "1k".
pub fn count(s: &str) -> Option<i64> {
    bytes(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantities() {
        assert_eq!(cpu_milli("4"), Some(4000));
        assert_eq!(cpu_milli("100m"), Some(100));
        assert_eq!(cpu_milli("3970m"), Some(3970));
        assert_eq!(bytes("500Mi"), Some(500 << 20));
        assert_eq!(bytes("32Gi"), Some(32 << 30));
        assert_eq!(bytes("1Ti"), Some(1 << 40));
        assert_eq!(count("110"), Some(110));
        assert_eq!(count("1M"), Some(1_000_000));
        assert_eq!(count("1k"), Some(1000));
    }

    /// The forms the apiserver's canonical writing produces.
    #[test]
    fn canonical_forms() {
        assert_eq!(cpu_milli("1k"), Some(1_000_000));
        assert_eq!(cpu_milli("1500m"), Some(1500));
        assert_eq!(cpu_milli("0.5"), Some(500));
        assert_eq!(cpu_milli("500u"), Some(1));
        assert_eq!(cpu_milli("1e3"), Some(1_000_000));
        assert_eq!(cpu_milli("7.501m"), Some(8));
        assert_eq!(bytes("1P"), Some(1_000_000_000_000_000));
        assert_eq!(bytes("12e6"), Some(12_000_000));
        assert_eq!(bytes("1536Mi"), Some(1536 << 20));
        assert_eq!(bytes("314572800m"), Some(314573));
        assert_eq!(bytes("1m"), Some(1));
        assert_eq!(bytes("0.5Gi"), Some(1 << 29));
        assert_eq!(bytes("1E"), Some(1_000_000_000_000_000_000));
        assert_eq!(bytes("1.5"), Some(2));
        assert_eq!(bytes("x"), None);
    }
}
