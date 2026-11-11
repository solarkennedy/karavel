//! The SDK door (ARCHITECTURE.md §8, §6a "Tier B"): a unix socket on
//! which a co-located process is handed the store itself rather than a
//! stream of it. The handshake passes three descriptors:
//!
//! - the **arena**, read-only: object bytes at arena offsets, read by the
//!   optimistic protocol of §8 (sequence, copy, sequence again);
//! - the **watch ring**, read-only: one 64-byte record per operation, the
//!   head a futex the applier wakes once per batch;
//! - a **staging region**, private to the connection and writable by the
//!   client: it encodes a batch of writes there and sends one small
//!   message naming the range. The door copies the range out, validates
//!   every entry, and submits them to the applier together.
//!
//! So a controller's read path has no socket in it at all, and its write
//! path has one round trip per batch, whatever the batch holds. What the
//! socket still carries is what shared memory cannot: the initial list (the
//! index is walked here, under an epoch pin a client must not hold), and
//! the fallback read for an object the client lost the race for or that
//! lives outside the arena file (objects over 64 KB).
//!
//! The values are the stored ones, exactly what the etcd seam reads and
//! writes (`etcd.rs`): for the kinds the gateway serves, the protobuf
//! message without `resourceVersion`; for everything else (the opaque
//! kind, keyed by the etcd key) the apiserver's bytes, envelope and all.
//! A write here is therefore indistinguishable from one the apiserver
//! made, and skips everything the apiserver does before a write:
//! defaulting, validation, admission. That is the contract of a proposer
//! (§4): it submits outcomes. The door checks what protects the store
//! (the key names the object in the bytes, the bytes decode as far as the
//! indexes read them), not what makes a good pod.
//!
//! This is the Tier 1 ABI of §9: layouts are this build's, the socket is
//! for processes of the same build on the same machine, and its file mode
//! (0600) is the access control. The read-only descriptors guard against
//! bugs, not against a hostile process of the same user.

use crate::store::{kind_index, RawOp, Store, LEASE, OPAQUE};
use bytes::Bytes;
use karavel_core::state::arena::{HEADER, LARGE_BIT};
use karavel_core::state::machine::layout_of;
use karavel_core::state::partial;
use karavel_core::state::{ApplyError, IKey, Record, SharedFile, RING_HEADER, RING_HEAD_AT};
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

pub const MAGIC: u64 = 0x4b52_564c_5344_4b31; // "KRVLSDK1"
/// Bumped whenever a layout here, in the arena's slot header or in the
/// ring changes.
pub const ABI: u32 = 1;

pub const OP_SUBMIT: u32 = 1;
pub const OP_LIST: u32 = 2;
pub const OP_FETCH: u32 = 3;

pub const ST_OK: u64 = 0;
pub const ST_CONFLICT: u64 = 1;
pub const ST_NOT_FOUND: u64 = 2;
pub const ST_EXISTS: u64 = 3;
pub const ST_INVALID: u64 = 4;
pub const ST_CAPACITY: u64 = 5;
/// A replicated store with no leader, or one that changed mid-write:
/// the write may or may not have happened.
pub const ST_UNAVAILABLE: u64 = 6;

/// `expected` in a staged entry: no version check.
pub const ANY: u64 = u64::MAX;

const ENTRY: usize = 24;
const STAGING_DEFAULT: usize = 64 << 20;
const STAGING_MAX: usize = 1 << 30;

pub static BATCHES: AtomicU64 = AtomicU64::new(0);
pub static OPS: AtomicU64 = AtomicU64::new(0);
pub static LISTS: AtomicU64 = AtomicU64::new(0);
pub static FETCHES: AtomicU64 = AtomicU64::new(0);
pub static REJECTED: AtomicU64 = AtomicU64::new(0);

/// Removes the socket when dropped. Connections end when their client
/// goes away; the accept thread ends with the process.
pub struct SdkHandle {
    path: PathBuf,
}

impl Drop for SdkHandle {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Serve the SDK door on `path`. The store must have been made with
/// `StoreOpts::shared`.
pub fn spawn_sdk(path: &Path, store: Arc<Store>) -> SdkHandle {
    let r = store.reader();
    assert!(
        r.arena.shared_file().is_some() && r.ring.shared_file().is_some(),
        "the SDK door needs a shared store (StoreOpts::shared)"
    );
    let _ = std::fs::remove_file(path);
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let listener =
        UnixListener::bind(path).unwrap_or_else(|e| panic!("bind {}: {e}", path.display()));
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    std::thread::Builder::new()
        .name("sdk-accept".into())
        .spawn(move || {
            for conn in listener.incoming() {
                let Ok(conn) = conn else { continue };
                let store = store.clone();
                let _ = std::thread::Builder::new()
                    .name("sdk-conn".into())
                    .spawn(move || {
                        if let Err(e) = serve(conn, &store) {
                            if e.kind() != std::io::ErrorKind::UnexpectedEof {
                                eprintln!("sdk: connection ended: {e}");
                            }
                        }
                    });
            }
        })
        .expect("sdk accept thread");
    SdkHandle {
        path: path.to_path_buf(),
    }
}

/// The door's read-only mapping of a connection's staging region.
struct Staging {
    file: SharedFile,
    base: *const u8,
}

impl Staging {
    fn new(len: usize) -> Staging {
        let file = SharedFile::create_sealed("karavel-staging", len);
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_SHARED,
                file.fd(),
                0,
            )
        };
        assert!(p != libc::MAP_FAILED, "mmap staging");
        Staging {
            file,
            base: p as *const u8,
        }
    }

    /// A private copy of `[off, off + len)`. The client can keep writing
    /// the region, so nothing is parsed in place: what is validated is
    /// what is applied.
    fn copy(&self, off: u64, len: u64) -> Option<Bytes> {
        let end = off.checked_add(len)?;
        if end > self.file.len() as u64 {
            return None;
        }
        let mut v = vec![0u8; len as usize];
        unsafe {
            std::ptr::copy_nonoverlapping(self.base.add(off as usize), v.as_mut_ptr(), v.len());
        }
        Some(Bytes::from(v))
    }
}

impl Drop for Staging {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base as *mut libc::c_void, self.file.len());
        }
    }
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

/// Send `data` with `fds` attached (SCM_RIGHTS).
fn send_with_fds(conn: &UnixStream, data: &[u8], fds: &[libc::c_int]) -> std::io::Result<()> {
    let fd_bytes = std::mem::size_of_val(fds);
    let space = unsafe { libc::CMSG_SPACE(fd_bytes as u32) } as usize;
    let mut control = vec![0u64; space.div_ceil(8)];
    let mut iov = libc::iovec {
        iov_base: data.as_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    unsafe {
        let mut msg: libc::msghdr = std::mem::zeroed();
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr() as *mut libc::c_void;
        msg.msg_controllen = space as _;
        let c = libc::CMSG_FIRSTHDR(&msg);
        (*c).cmsg_level = libc::SOL_SOCKET;
        (*c).cmsg_type = libc::SCM_RIGHTS;
        (*c).cmsg_len = libc::CMSG_LEN(fd_bytes as u32) as _;
        std::ptr::copy_nonoverlapping(fds.as_ptr() as *const u8, libc::CMSG_DATA(c), fd_bytes);
        let n = libc::sendmsg(conn.as_raw_fd(), &msg, libc::MSG_NOSIGNAL);
        if n < 0 {
            return Err(std::io::Error::last_os_error());
        }
        if n as usize != data.len() {
            return Err(std::io::Error::other("short hello"));
        }
    }
    Ok(())
}

fn respond(
    conn: &mut UnixStream,
    status: u64,
    count: u64,
    x: u64,
    payload: &[u8],
) -> std::io::Result<()> {
    let mut out = Vec::with_capacity(32 + payload.len());
    for v in [status, count, x, payload.len() as u64] {
        out.extend_from_slice(&v.to_le_bytes());
    }
    out.extend_from_slice(payload);
    conn.write_all(&out)
}

fn serve(mut conn: UnixStream, store: &Arc<Store>) -> std::io::Result<()> {
    // Hello: magic, ABI, staging size wanted (MiB, 0 for the default).
    let mut hello = [0u8; 16];
    conn.read_exact(&mut hello)?;
    if u64_at(&hello, 0) != MAGIC || u32_at(&hello, 8) != ABI {
        respond(
            &mut conn,
            ST_INVALID,
            0,
            ABI as u64,
            b"karavel sdk: wrong magic or ABI",
        )?;
        return Ok(());
    }
    let want = (u32_at(&hello, 12) as usize) << 20;
    let staging = Staging::new(if want == 0 {
        STAGING_DEFAULT
    } else {
        want.min(STAGING_MAX)
    });
    let reader = store.snapshot_reader();
    let arena = reader.arena.shared_file().expect("shared arena");
    let ring = reader.ring.shared_file().expect("shared ring");
    let (arena_ro, ring_ro) = (arena.read_only()?, ring.read_only()?);
    let mut h = Vec::with_capacity(96);
    for v in [
        MAGIC,
        ABI as u64,
        arena.len() as u64,
        reader.arena.chunk_size() as u64,
        reader.ring.map_len() as u64,
        reader.ring.capacity(),
        reader.first_index(),
        staging.file.len() as u64,
        HEADER as u64,
        LARGE_BIT,
        RING_HEADER as u64,
        RING_HEAD_AT as u64,
    ] {
        h.extend_from_slice(&v.to_le_bytes());
    }
    send_with_fds(
        &conn,
        &h,
        &[arena_ro.as_raw_fd(), ring_ro.as_raw_fd(), staging.file.fd()],
    )?;
    drop((arena_ro, ring_ro));

    let mut req = [0u8; 32];
    loop {
        conn.read_exact(&mut req)?;
        let (op, a, b, c) = (
            u32_at(&req, 0),
            u32_at(&req, 4),
            u64_at(&req, 8),
            u64_at(&req, 16),
        );
        match op {
            OP_SUBMIT => {
                let results = submit(store, &staging, a as usize, b, c);
                let Some(results) = results else {
                    REJECTED.fetch_add(1, Relaxed);
                    respond(&mut conn, ST_INVALID, 0, 0, b"malformed batch")?;
                    continue;
                };
                BATCHES.fetch_add(1, Relaxed);
                OPS.fetch_add(results.len() as u64, Relaxed);
                let mut out = Vec::with_capacity(results.len() * 16);
                for r in &results {
                    let (st, v) = match r {
                        Ok(rv) => (ST_OK, *rv),
                        Err(ApplyError::Conflict { current }) => (ST_CONFLICT, *current),
                        Err(ApplyError::NotFound) => (ST_NOT_FOUND, 0),
                        Err(ApplyError::AlreadyExists { current }) => (ST_EXISTS, *current),
                        Err(ApplyError::Decode(_)) => (ST_INVALID, 0),
                        Err(ApplyError::CapacityExceeded) => (ST_CAPACITY, 0),
                        Err(ApplyError::Unavailable(_)) => (ST_UNAVAILABLE, 0),
                    };
                    out.extend_from_slice(&st.to_le_bytes());
                    out.extend_from_slice(&v.to_le_bytes());
                }
                respond(
                    &mut conn,
                    ST_OK,
                    results.len() as u64,
                    store.current_rv(),
                    &out,
                )?;
            }
            OP_LIST => {
                // `b` bytes of name prefix follow (the opaque kind is one
                // keyspace; a client wants one resource's keys).
                if b > 4096 {
                    return Err(std::io::Error::other("list prefix too long"));
                }
                let mut prefix = vec![0u8; b as usize];
                conn.read_exact(&mut prefix)?;
                let prefix = String::from_utf8_lossy(&prefix).into_owned();
                LISTS.fetch_add(1, Relaxed);
                let code = a as u8;
                let mut out = Vec::new();
                let mut n = 0u64;
                let index = {
                    let _g = reader.pin();
                    let snap = reader.snapshot();
                    reader.scan_entries_at(snap, |ik, e| {
                        if ik.kind != code {
                            return;
                        }
                        if !prefix.is_empty()
                            && !reader
                                .interner
                                .resolve(ik.name)
                                .is_some_and(|s| s.starts_with(&prefix))
                        {
                            return;
                        }
                        out.extend_from_slice(&ik.ns.to_le_bytes());
                        out.extend_from_slice(&ik.name.to_le_bytes());
                        out.extend_from_slice(&e.offset.to_le_bytes());
                        out.extend_from_slice(&e.seq.to_le_bytes());
                        out.extend_from_slice(&e.rv.to_le_bytes());
                        n += 1;
                    });
                    snap.index
                };
                respond(&mut conn, ST_OK, n, index, &out)?;
            }
            OP_FETCH => {
                // The current object under a ring record's ids, by copy:
                // the fallback of §8 step 4, and the only way to an
                // object outside the arena file.
                FETCHES.fetch_add(1, Relaxed);
                let ik = IKey {
                    kind: a as u8,
                    ns: b as u32,
                    name: c as u32,
                };
                let got = {
                    let _g = reader.pin();
                    reader
                        .entry_of(ik)
                        .map(|e| (e.rv, reader.arena.with_bytes(e.offset, |b| b.to_vec())))
                };
                match got {
                    Some((rv, bytes)) => respond(&mut conn, ST_OK, 1, rv, &bytes)?,
                    None => respond(&mut conn, ST_NOT_FOUND, 0, reader.index(), &[])?,
                }
            }
            _ => return Err(std::io::Error::other(format!("unknown request {op}"))),
        }
    }
}

/// Decode `count` staged entries from `[off, off + len)` and apply them.
/// `None` if the range or the framing is wrong (nothing is applied); an
/// entry that is well framed but not acceptable gets its own
/// `ST_INVALID` and the rest of the batch proceeds, as a version conflict
/// would.
///
/// An entry, 8-byte aligned: `op: u8` (1 put, 2 delete), `kind: u8`,
/// `ns_len: u16`, `name_len: u32`, `value_len: u32`, 4 bytes of padding,
/// `expected: u64` ([`ANY`], 0 for "must not exist", or a version), then
/// namespace, name and value.
fn submit(
    store: &Store,
    staging: &Staging,
    count: usize,
    off: u64,
    len: u64,
) -> Option<Vec<Result<u64, ApplyError>>> {
    let buf = staging.copy(off, len)?;
    let mut at = 0usize;
    let mut ops = Vec::with_capacity(count.min(1 << 16));
    // Where each entry's answer comes from: a verdict here, or the
    // applier's for the n-th op submitted.
    let mut verdicts: Vec<Option<ApplyError>> = Vec::with_capacity(count.min(1 << 16));
    for _ in 0..count {
        if buf.len() - at < ENTRY {
            return None;
        }
        let (op, code) = (buf[at], buf[at + 1]);
        let ns_len = u16::from_le_bytes([buf[at + 2], buf[at + 3]]) as usize;
        let name_len = u32_at(&buf, at + 4) as usize;
        let value_len = u32_at(&buf, at + 8) as usize;
        let expected = u64_at(&buf, at + 16);
        let body = at + ENTRY;
        let end = body
            .checked_add(ns_len)?
            .checked_add(name_len)?
            .checked_add(value_len)?;
        if end > buf.len() {
            return None;
        }
        at = end.checked_add(7)? & !7;
        let ns = std::str::from_utf8(&buf[body..body + ns_len]);
        let name = std::str::from_utf8(&buf[body + ns_len..body + ns_len + name_len]);
        let value = buf.slice(body + ns_len + name_len..end);
        let expected = (expected != ANY).then_some(expected);
        let raw = match (kind_index(code), ns, name) {
            (Some(k), Ok(ns), Ok(name)) if k != LEASE && !name.is_empty() => match op {
                1 if acceptable(k, code, ns, name, &value) => Some(RawOp::Put {
                    k,
                    ns: ns.to_string(),
                    name: name.to_string(),
                    bytes: value,
                    expected,
                }),
                2 => Some(RawOp::Delete {
                    k,
                    ns: ns.to_string(),
                    name: name.to_string(),
                    expected,
                }),
                _ => None,
            },
            _ => None,
        };
        match raw {
            Some(r) => {
                ops.push(r);
                verdicts.push(None);
            }
            None => verdicts.push(Some(ApplyError::Decode("rejected at the door"))),
        }
    }
    let rejected = verdicts.iter().filter(|v| v.is_some()).count();
    if rejected > 0 {
        REJECTED.fetch_add(rejected as u64, Relaxed);
    }
    let mut applied = store.raw_batch(ops).into_iter();
    Some(
        verdicts
            .into_iter()
            .map(|v| match v {
                Some(e) => Err(e),
                None => applied
                    .next()
                    .unwrap_or(Err(ApplyError::Decode("applier stopped"))),
            })
            .collect(),
    )
}

/// What the door insists on before a value reaches the applier: for a
/// kind the indexes decode, the bytes are a message whose own name and
/// namespace are the key's (an object filed under another's key would be
/// served, scheduled and watched as that other object). A
/// `resourceVersion` left in the bytes is harmless: the log index is
/// merged over it on the way out. Opaque values are the apiserver's
/// keyspace and are taken as they are, as its etcd would.
fn acceptable(k: usize, code: u8, ns: &str, name: &str, value: &[u8]) -> bool {
    if k == OPAQUE {
        return ns.is_empty();
    }
    let Ok(p) = partial::decode(layout_of(code), value) else {
        return false;
    };
    let want_ns = if crate::store::KINDS[k].namespaced {
        ns
    } else {
        ""
    };
    p.name == name && p.namespace == want_ns
}

const _: () = assert!(std::mem::size_of::<Record>() == 64);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{kind_code, StoreOpts, POD};
    use karavel_core::state::OP_PUT;
    use karavel_k8s_proto::k8s::io::api::core::v1 as core;
    use karavel_k8s_proto::k8s::io::apimachinery::pkg::apis::meta::v1 as meta;
    use prost::Message;
    use std::os::fd::{FromRawFd, OwnedFd};

    fn pod(name: &str) -> Vec<u8> {
        core::Pod {
            metadata: Some(meta::ObjectMeta {
                name: Some(name.into()),
                namespace: Some("default".into()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .encode_to_vec()
    }

    fn entry(out: &mut Vec<u8>, op: u8, ns: &str, name: &str, value: &[u8], expected: u64) {
        out.push(op);
        out.push(kind_code(POD));
        out.extend_from_slice(&(ns.len() as u16).to_le_bytes());
        out.extend_from_slice(&(name.len() as u32).to_le_bytes());
        out.extend_from_slice(&(value.len() as u32).to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(&expected.to_le_bytes());
        out.extend_from_slice(ns.as_bytes());
        out.extend_from_slice(name.as_bytes());
        out.extend_from_slice(value);
        while !out.len().is_multiple_of(8) {
            out.push(0);
        }
    }

    fn map(fd: &OwnedFd, len: usize, write: bool) -> *mut u8 {
        let prot = if write {
            libc::PROT_READ | libc::PROT_WRITE
        } else {
            libc::PROT_READ
        };
        let p = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                prot,
                libc::MAP_SHARED,
                fd.as_raw_fd(),
                0,
            )
        };
        assert!(p != libc::MAP_FAILED);
        p as *mut u8
    }

    fn request(conn: &mut UnixStream, op: u32, a: u32, b: u64, c: u64) -> (u64, u64, u64, Vec<u8>) {
        let mut req = Vec::new();
        req.extend_from_slice(&op.to_le_bytes());
        req.extend_from_slice(&a.to_le_bytes());
        for v in [b, c, 0] {
            req.extend_from_slice(&v.to_le_bytes());
        }
        conn.write_all(&req).unwrap();
        let mut h = [0u8; 32];
        conn.read_exact(&mut h).unwrap();
        let mut payload = vec![0u8; u64_at(&h, 24) as usize];
        conn.read_exact(&mut payload).unwrap();
        (u64_at(&h, 0), u64_at(&h, 8), u64_at(&h, 16), payload)
    }

    /// The whole door from a client's side: descriptors, a staged batch
    /// with one entry the door must refuse, the list, the object read
    /// through the arena mapping, the ring, and the fetch fallback.
    #[test]
    fn door_end_to_end() {
        let store = Arc::new(Store::with_opts(StoreOpts {
            arena_chunk_bytes: 1 << 22,
            arena_chunks: 8,
            ring_capacity: 1 << 10,
            capacity: 4096,
            shared: true,
            ..StoreOpts::default()
        }));
        let dir = std::env::temp_dir().join(format!("karavel-sdk-test-{}", std::process::id()));
        let path = dir.join("sdk.sock");
        let _door = spawn_sdk(&path, store.clone());
        let mut conn = UnixStream::connect(&path).unwrap();
        let mut hello = Vec::new();
        hello.extend_from_slice(&MAGIC.to_le_bytes());
        hello.extend_from_slice(&ABI.to_le_bytes());
        hello.extend_from_slice(&1u32.to_le_bytes());
        conn.write_all(&hello).unwrap();

        let mut h = [0u8; 96];
        let mut control = [0u64; 8];
        let fds: Vec<OwnedFd> = unsafe {
            let mut iov = libc::iovec {
                iov_base: h.as_mut_ptr() as *mut libc::c_void,
                iov_len: h.len(),
            };
            let mut msg: libc::msghdr = std::mem::zeroed();
            msg.msg_iov = &mut iov;
            msg.msg_iovlen = 1;
            msg.msg_control = control.as_mut_ptr() as *mut libc::c_void;
            msg.msg_controllen = std::mem::size_of_val(&control) as _;
            let n = libc::recvmsg(conn.as_raw_fd(), &mut msg, libc::MSG_WAITALL);
            assert_eq!(n, 96);
            let c = libc::CMSG_FIRSTHDR(&msg);
            assert!(!c.is_null() && (*c).cmsg_type == libc::SCM_RIGHTS);
            let p = libc::CMSG_DATA(c) as *const libc::c_int;
            (0..3)
                .map(|i| OwnedFd::from_raw_fd(p.add(i).read_unaligned()))
                .collect()
        };
        assert_eq!(u64_at(&h, 0), MAGIC);
        let (arena_len, ring_len, ring_cap, first_index, staging_len) = (
            u64_at(&h, 16) as usize,
            u64_at(&h, 32) as usize,
            u64_at(&h, 40),
            u64_at(&h, 48),
            u64_at(&h, 56) as usize,
        );
        assert_eq!(staging_len, 1 << 20);
        let arena = map(&fds[0], arena_len, false);
        let ring = map(&fds[1], ring_len, false);
        let staging = map(&fds[2], staging_len, true);
        // The staging file cannot be shrunk under the door's mapping.
        assert!(unsafe { libc::ftruncate(fds[2].as_raw_fd(), 4096) } != 0);

        let mut batch = Vec::new();
        entry(&mut batch, 1, "default", "a", &pod("a"), 0);
        entry(&mut batch, 1, "default", "b", &pod("b"), 0);
        entry(&mut batch, 1, "default", "c", &pod("not-c"), 0);
        entry(&mut batch, 1, "default", "a", &pod("a"), 0);
        entry(&mut batch, 2, "default", "b", &[], ANY);
        unsafe { std::ptr::copy_nonoverlapping(batch.as_ptr(), staging.add(64), batch.len()) };
        let (st, count, _, res) = request(&mut conn, OP_SUBMIT, 5, 64, batch.len() as u64);
        assert_eq!((st, count), (ST_OK, 5));
        let status: Vec<u64> = (0..5).map(|i| u64_at(&res, i * 16)).collect();
        assert_eq!(status, vec![ST_OK, ST_OK, ST_INVALID, ST_EXISTS, ST_OK]);
        let rv_a = u64_at(&res, 8);
        assert_eq!(u64_at(&res, 3 * 16 + 8), rv_a);
        assert_eq!(store.count(POD), 1);
        // A range outside the region applies nothing.
        let (st, ..) = request(&mut conn, OP_SUBMIT, 1, staging_len as u64 - 8, 64);
        assert_eq!(st, ST_INVALID);

        let (st, count, index, list) = request(&mut conn, OP_LIST, kind_code(POD) as u32, 0, 0);
        assert_eq!((st, count), (ST_OK, 1));
        assert_eq!(index, store.current_rv());
        let (ns_id, name_id, offset, seq, rv) = (
            u32_at(&list, 0),
            u32_at(&list, 4),
            u64_at(&list, 8),
            u64_at(&list, 16),
            u64_at(&list, 24),
        );
        assert_eq!(rv, rv_a);
        let object = |offset: u64, seq: u64| unsafe {
            let h = std::slice::from_raw_parts(arena.add(offset as usize), HEADER);
            assert_eq!(u64_at(h, 0), seq);
            let len = u64_at(h, 16) as usize;
            std::slice::from_raw_parts(arena.add(offset as usize + HEADER), len).to_vec()
        };
        assert_eq!(object(offset, seq), pod("a"));

        // The ring: capacity in the header, three records, the first one
        // the put of `a` at the offset the list gave.
        let ring_bytes = unsafe { std::slice::from_raw_parts(ring, ring_len) };
        assert_eq!(u64_at(ring_bytes, 8), ring_cap);
        assert_eq!(u64_at(ring_bytes, RING_HEAD_AT), 3);
        let at = RING_HEADER + (rv_a - first_index) as usize * 64;
        let rec = &ring_bytes[at..at + 64];
        assert_eq!(u64_at(rec, 0), rv_a);
        assert_eq!(u64_at(rec, 8), offset);
        assert_eq!(u64_at(rec, 16), seq);
        assert_eq!((u32_at(rec, 32), u32_at(rec, 36)), (ns_id, name_id));
        assert_eq!((rec[40], rec[41]), (kind_code(POD), OP_PUT));

        let (st, _, rv, bytes) = request(
            &mut conn,
            OP_FETCH,
            kind_code(POD) as u32,
            ns_id as u64,
            name_id as u64,
        );
        assert_eq!((st, rv, bytes), (ST_OK, rv_a, pod("a")));
        let (st, ..) = request(
            &mut conn,
            OP_FETCH,
            kind_code(POD) as u32,
            ns_id as u64,
            1 << 30,
        );
        assert_eq!(st, ST_NOT_FOUND);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
