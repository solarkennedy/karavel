//! Kubernetes resource quantities, the subset scheduler_perf templates use.

/// Parse a CPU quantity to millicores: "4" → 4000, "100m" → 100, "0.5" → 500.
pub fn cpu_milli(s: &str) -> Option<i64> {
    let s = s.trim();
    if let Some(m) = s.strip_suffix('m') {
        return m.parse::<i64>().ok();
    }
    let f: f64 = s.parse().ok()?;
    Some((f * 1000.0).round() as i64)
}

/// Parse a memory quantity to bytes: "500Mi", "32Gi", "1Ti", "1k", "1000".
pub fn bytes(s: &str) -> Option<i64> {
    let s = s.trim();
    let suffixes: [(&str, i64); 10] = [
        ("Ei", 1 << 60),
        ("Pi", 1 << 50),
        ("Ti", 1 << 40),
        ("Gi", 1 << 30),
        ("Mi", 1 << 20),
        ("Ki", 1 << 10),
        ("E", 1_000_000_000_000_000_000),
        ("T", 1_000_000_000_000),
        ("G", 1_000_000_000),
        ("M", 1_000_000),
    ];
    for (suf, mul) in suffixes {
        if let Some(n) = s.strip_suffix(suf) {
            let f: f64 = n.parse().ok()?;
            return Some((f * mul as f64).round() as i64);
        }
    }
    if let Some(n) = s.strip_suffix('k') {
        let f: f64 = n.parse().ok()?;
        return Some((f * 1000.0).round() as i64);
    }
    if let Some(m) = s.strip_suffix('m') {
        // milli-bytes, as in "1m": round up to a byte.
        let f: f64 = m.parse().ok()?;
        return Some((f / 1000.0).ceil() as i64);
    }
    let f: f64 = s.parse().ok()?;
    Some(f.round() as i64)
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
}
