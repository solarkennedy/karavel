//! Phase 0 measurement 3, gateway side: Lease renewals at a rate stock kwok
//! cannot generate on a small machine (kwok costs ~4 ms CPU per renewal,
//! which is why k8s-1M ran 100 controllers on 400 cores). Opens `conns`
//! keep-alive HTTP/1.1 connections to the in-process gateway and PUTs each
//! node's Lease the way kwok does, with `watchers` extra streams on the Lease
//! collection standing in for other kwok processes' Lease informers (each
//! kwok process watches every Lease in `kube-node-lease`).

use karavel_gateway::{spawn_server, Store, LEASE, NAMESPACE, NODE};
use serde_json::json;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(clap::Args, Debug)]
pub struct FloodArgs {
    #[arg(long, default_value_t = 10000)]
    pub nodes: usize,
    /// Client connections, each renewing nodes/conns leases round-robin.
    #[arg(long, default_value_t = 8)]
    pub conns: usize,
    /// Target total renewals per second; 0 = as fast as possible.
    #[arg(long, default_value_t = 0)]
    pub rate: u64,
    /// Extra Lease watchers (other kwok processes' informers).
    #[arg(long, default_value_t = 0)]
    pub watchers: usize,
    #[arg(long, default_value_t = 20)]
    pub secs: u64,
    #[arg(long, default_value_t = 4)]
    pub workers: usize,
    #[arg(long, default_value = "127.0.0.1:6444")]
    pub listen: String,
    /// What to flood: lease PUTs (default), bare GET /healthz, or the store's
    /// update path on one thread with no HTTP at all.
    #[arg(long, value_enum, default_value_t = Mode::Put)]
    pub mode: Mode,
}

#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    Put,
    Healthz,
    Store,
}

/// CPU seconds of this process's threads whose name starts with `prefix`.
pub fn threads_cpu_secs(prefix: &str) -> f64 {
    let mut total = 0.0;
    let Ok(dir) = std::fs::read_dir("/proc/self/task") else {
        return 0.0;
    };
    for e in dir.flatten() {
        let Ok(s) = std::fs::read_to_string(e.path().join("stat")) else {
            continue;
        };
        let Some((head, rest)) = s.rsplit_once(')') else {
            continue;
        };
        let comm = head.split_once('(').map(|(_, c)| c).unwrap_or("");
        if !comm.starts_with(prefix) {
            continue;
        }
        let f: Vec<&str> = rest.split_whitespace().collect();
        let u: f64 = f.get(11).and_then(|x| x.parse().ok()).unwrap_or(0.0);
        let st: f64 = f.get(12).and_then(|x| x.parse().ok()).unwrap_or(0.0);
        total += (u + st) / 100.0;
    }
    total
}

/// One HTTP/1.1 request on a keep-alive connection. Returns status and body.
fn http(stream: &mut TcpStream, req: &[u8], buf: &mut Vec<u8>) -> std::io::Result<(u16, Vec<u8>)> {
    stream.write_all(req)?;
    buf.clear();
    let mut tmp = [0u8; 8192];
    let header_end;
    loop {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "closed",
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(p) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = p + 4;
            break;
        }
    }
    let head = std::str::from_utf8(&buf[..header_end]).unwrap_or("");
    let code: u16 = head
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse().ok())
        .unwrap_or(0);
    let len: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < header_end + len {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok((code, buf[header_end..header_end + len].to_vec()))
}

fn rv_of(body: &[u8]) -> Option<u64> {
    let key = b"\"resourceVersion\":\"";
    let p = body.windows(key.len()).position(|w| w == key)? + key.len();
    let end = body[p..].iter().position(|&c| c == b'"')? + p;
    std::str::from_utf8(&body[p..end]).ok()?.parse().ok()
}

fn lease_body(name: &str, rv: u64, renew: u64) -> Vec<u8> {
    format!(
        r#"{{"apiVersion":"coordination.k8s.io/v1","kind":"Lease","metadata":{{"name":"{name}","namespace":"kube-node-lease","resourceVersion":"{rv}","ownerReferences":[{{"apiVersion":"v1","kind":"Node","name":"{name}","uid":"00000000-0000-4000-8000-000000000001"}}]}},"spec":{{"holderIdentity":"flood_00000000-0000-0000-0000-000000000000","leaseDurationSeconds":40,"renewTime":"2026-10-22T12:00:{:02}.{:06}Z"}}}}"#,
        renew % 60,
        renew % 1_000_000
    )
    .into_bytes()
}

pub fn run(a: FloodArgs) {
    let addr: std::net::SocketAddr = a.listen.parse().expect("listen addr");
    let store = Arc::new(Store::new());
    let _server = spawn_server(addr, store.clone(), a.workers);
    let t0 = Instant::now();
    while TcpStream::connect(addr).is_err() {
        assert!(
            t0.elapsed() < Duration::from_secs(10),
            "gateway did not start"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    store
        .create(
            NAMESPACE,
            "",
            json!({"metadata": {"name": "kube-node-lease"}}),
        )
        .unwrap();
    let mut rvs = Vec::with_capacity(a.nodes);
    for i in 0..a.nodes {
        let name = format!("kwok-node-{i}");
        store
            .create(
                NODE,
                "",
                json!({"metadata": {"name": name, "labels": {"kwok-group": "0"}}}),
            )
            .unwrap();
        let l: serde_json::Value = serde_json::from_slice(&lease_body(&name, 0, 0)).unwrap();
        let obj = store.create(LEASE, "kube-node-lease", l).unwrap();
        rvs.push(obj.rv);
    }
    let start_rv = store.current_rv();

    if a.mode == Mode::Store {
        let n = 200_000usize;
        let mut rv = rvs[0];
        let body: serde_json::Value =
            serde_json::from_slice(&lease_body("kwok-node-0", rv, 0)).unwrap();
        let t = Instant::now();
        for i in 0..n {
            let mut b = body.clone();
            b["metadata"]["resourceVersion"] = serde_json::Value::String(rv.to_string());
            b["spec"]["renewTime"] =
                serde_json::Value::String(format!("2026-10-22T12:00:00.{:06}Z", i));
            rv = store
                .update(LEASE, "kube-node-lease", "kwok-node-0", b, false)
                .unwrap()
                .rv;
        }
        let per = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        for _ in 0..n {
            let _ = store.get(LEASE, "kube-node-lease", "kwok-node-0").unwrap();
        }
        let per_get = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        let t = Instant::now();
        let bytes = lease_body("kwok-node-0", rv, 0);
        for _ in 0..n {
            let v: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            let out = serde_json::to_vec(&v).unwrap();
            std::hint::black_box(out);
        }
        let per_json = t.elapsed().as_secs_f64() * 1e6 / n as f64;
        println!("store update (no HTTP) µs/op: {per:.2}  get µs/op: {per_get:.3}  json decode+encode of a {} B lease µs: {per_json:.2}", bytes.len());
        return;
    }

    let stop = Arc::new(AtomicBool::new(false));
    let puts = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let watched = Arc::new(AtomicU64::new(0));
    let lat = Arc::new(std::sync::Mutex::new(Vec::<u32>::new()));

    // Watchers first, so they see every renewal.
    let mut handles = Vec::new();
    for _ in 0..a.watchers {
        let stop = stop.clone();
        let watched = watched.clone();
        handles.push(std::thread::spawn(move || {
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
            let req = format!(
                "GET /apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases?watch=true&resourceVersion={start_rv}&timeoutSeconds=3600 HTTP/1.1\r\nHost: gw\r\n\r\n"
            );
            s.write_all(req.as_bytes()).unwrap();
            let mut buf = vec![0u8; 1 << 16];
            let mut tail = 0u8;
            while !stop.load(Relaxed) {
                match s.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => {
                        let mut c = 0u64;
                        for &b in &buf[..n] {
                            if tail == b'}' && b == b'\n' {
                                c += 1;
                            }
                            tail = b;
                        }
                        watched.fetch_add(c, Relaxed);
                    }
                    Err(_) => continue,
                }
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(200));

    let mode = a.mode;
    let per_conn = a.nodes.div_ceil(a.conns);
    let interval = if a.rate > 0 {
        Some(Duration::from_secs_f64(a.conns as f64 / a.rate as f64))
    } else {
        None
    };
    let gw0 = threads_cpu_secs("gw-worker");
    let w0 = store.stats.watch_events.load(Relaxed);
    let run_start = Instant::now();
    for c in 0..a.conns {
        let stop = stop.clone();
        let puts = puts.clone();
        let errors = errors.clone();
        let lat = lat.clone();
        let lo = c * per_conn;
        let hi = ((c + 1) * per_conn).min(a.nodes);
        let mut my_rvs: Vec<u64> = rvs[lo..hi.max(lo)].to_vec();
        handles.push(std::thread::spawn(move || {
            if my_rvs.is_empty() {
                return;
            }
            let mut s = TcpStream::connect(addr).unwrap();
            s.set_nodelay(true).unwrap();
            let mut buf = Vec::with_capacity(8192);
            let mut local_lat = Vec::new();
            let mut i = 0usize;
            let mut renew = 0u64;
            let mut next = Instant::now();
            while !stop.load(Relaxed) {
                if let Some(iv) = interval {
                    let now = Instant::now();
                    if now < next {
                        std::thread::sleep(next - now);
                    }
                    next += iv;
                }
                let name = format!("kwok-node-{}", lo + i);
                let mut r;
                if mode == Mode::Healthz {
                    r = b"GET /healthz HTTP/1.1\r\nHost: gw\r\n\r\n".to_vec();
                } else {
                    let body = lease_body(&name, my_rvs[i], renew);
                    let req = format!(
                        "PUT /apis/coordination.k8s.io/v1/namespaces/kube-node-lease/leases/{name} HTTP/1.1\r\nHost: gw\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                        body.len()
                    );
                    r = req.into_bytes();
                    r.extend_from_slice(&body);
                }
                let t = Instant::now();
                match http(&mut s, &r, &mut buf) {
                    Ok((200, b)) => {
                        local_lat.push(t.elapsed().as_micros() as u32);
                        if let Some(rv) = rv_of(&b) {
                            my_rvs[i] = rv;
                        }
                        puts.fetch_add(1, Relaxed);
                    }
                    Ok((code, b)) => {
                        errors.fetch_add(1, Relaxed);
                        if errors.load(Relaxed) < 3 {
                            eprintln!("PUT {name}: {code} {}", String::from_utf8_lossy(&b));
                        }
                    }
                    Err(e) => {
                        errors.fetch_add(1, Relaxed);
                        eprintln!("conn {c}: {e}");
                        break;
                    }
                }
                i += 1;
                if i == my_rvs.len() {
                    i = 0;
                    renew += 1;
                }
            }
            lat.lock().unwrap().extend(local_lat);
        }));
    }
    std::thread::sleep(Duration::from_secs(a.secs));
    stop.store(true, Relaxed);
    let elapsed = run_start.elapsed().as_secs_f64();
    for h in handles {
        let _ = h.join();
    }
    let gw = threads_cpu_secs("gw-worker") - gw0;
    let n = puts.load(Relaxed);
    let wev = store.stats.watch_events.load(Relaxed) - w0;
    let mut l = lat.lock().unwrap();
    l.sort_unstable();
    let pct = |q: f64| {
        if l.is_empty() {
            return 0u32;
        }
        let rank = ((q * l.len() as f64).ceil() as usize).clamp(1, l.len());
        l[rank - 1]
    };
    println!();
    println!(
        "lease flood: {} leases, {} conns, {} watchers, {} workers, {:.1}s",
        a.nodes, a.conns, a.watchers, a.workers, elapsed
    );
    println!(
        "{:<34} {:>12}",
        "PUT/s",
        format!("{:.0}", n as f64 / elapsed)
    );
    println!("{:<34} {:>12}", "errors", errors.load(Relaxed));
    println!(
        "{:<34} {:>12}",
        "409 conflicts",
        store.stats.conflicts.load(Relaxed)
    );
    println!(
        "{:<34} {:>12}",
        "PUT latency p50/p99/max (µs)",
        format!(
            "{}/{}/{}",
            pct(0.5),
            pct(0.99),
            l.last().copied().unwrap_or(0)
        )
    );
    println!("{:<34} {:>12}", "watch events delivered", wev);
    println!(
        "{:<34} {:>12}",
        "watch events read by clients",
        watched.load(Relaxed)
    );
    println!(
        "{:<34} {:>12}",
        "gateway worker CPU (cores)",
        format!("{:.2}", gw / elapsed)
    );
    println!(
        "{:<34} {:>12}",
        "gateway CPU µs per PUT (incl. fan-out)",
        format!("{:.1}", gw * 1e6 / n.max(1) as f64)
    );
    println!(
        "{:<34} {:>12}",
        "gateway CPU µs per PUT + watch event",
        format!("{:.1}", gw * 1e6 / (n + wev).max(1) as f64)
    );
}
