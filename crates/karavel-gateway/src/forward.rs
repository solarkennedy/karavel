//! Lease calls on a replica that is not leading, passed to the one that
//! is (ARCHITECTURE.md §4, §7; `docs/phase2`, "Leases from a follower").
//!
//! Leases are the leader's soft state: a renewal is a heartbeat into the
//! leader's map, never a log entry, so no other replica has them. A
//! kubelet or an apiserver beside another replica still has to read and
//! renew its Leases there, so that replica passes each Lease call to the
//! leader over the replication transport's application calls
//! (`karavel_repl::Node::app_call_start`, `app_stream`) and hands back
//! the leader's answer:
//!
//! - **A request at the API** (create, get, list, renew, update, patch,
//!   delete) goes whole: method, path, headers, body and the caller's
//!   certificate identity. The leader runs it through its own router,
//!   so the node authorizer, the conflict check and the routing of the
//!   renewal to its holder's watches are the leader's, unchanged.
//! - **A request at the etcd seam** (range, put, delete, txn on a
//!   `/registry/leases` key) goes whole too, to a seam the leader keeps
//!   for the purpose whether or not an apiserver is connected to it.
//! - **A watch** (either door) is the leader's watch relayed as a
//!   stream of events; it ends when the leader stops leading, and the
//!   client opens it again, at whoever leads then.
//!
//! Every call costs a round trip to the leader, and a list is one frame.
//! That is the price of the first increment; a gateway tier that batches
//! heartbeats is Phase 2b's (§11).

use crate::api::CertPrincipal;
use crate::etcd::{Headless, SeamReq};
use crate::store::{ApiError, Event, EventType, Filter, Store, WatchErr};
use axum::body::Body;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, Request, Response, Uri};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_bytes::ByteBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::mpsc;
use tower::ServiceExt;

/// How long a forwarded call waits for the leader's answer.
const TTL: Duration = Duration::from_secs(5);

/// Marks a request the leader is running for another replica: it is
/// answered here or refused, never passed on again.
#[derive(Clone)]
pub(crate) struct Forwarded;

#[derive(Serialize, Deserialize)]
enum Call {
    Http(HttpReq),
    Seam(SeamReq),
}

#[derive(Serialize, Deserialize)]
struct HttpReq {
    method: String,
    uri: String,
    headers: Vec<(String, ByteBuf)>,
    body: ByteBuf,
    /// The caller's certificate identity, as the replica it connected
    /// to verified it: name, in `system:nodes`, groups.
    cert: Option<(String, bool, Vec<String>)>,
}

#[derive(Serialize, Deserialize)]
struct HttpResp {
    status: u16,
    headers: Vec<(String, ByteBuf)>,
    body: ByteBuf,
}

/// The leader's Lease version after the call and the response message,
/// or a gRPC status.
type SeamResp = Result<(u64, ByteBuf), (i32, String)>;

#[derive(Serialize, Deserialize)]
struct WatchReq {
    ns: Option<String>,
    /// `None`: from now, no replay.
    from_rv: Option<u64>,
    principal: Option<String>,
}

#[derive(Serialize, Deserialize)]
enum WatchFrame {
    Events(Vec<WireEvent>),
    /// The history no longer reaches back to the version asked for.
    Gone,
    /// The callee is not leading, or stopped.
    Ended,
}

#[derive(Serialize, Deserialize)]
struct WireEvent {
    ty: u8,
    rv: u64,
    json: ByteBuf,
    writer: Option<String>,
}

fn wire(ev: &Event) -> WireEvent {
    WireEvent {
        ty: match ev.ty {
            EventType::Added => 0,
            EventType::Modified => 1,
            EventType::Deleted => 2,
        },
        rv: ev.rv,
        json: ByteBuf::from(ev.obj.json().to_vec()),
        writer: ev.obj.writer.as_ref().map(|w| w.to_string()),
    }
}

fn enc<T: Serialize>(v: &T) -> Vec<u8> {
    bincode::serialize(v).expect("encode")
}

fn unavailable(why: impl std::fmt::Display) -> ApiError {
    ApiError::unavailable(format!("Leases are served by the leader replica: {why}"))
}

/// Hop-by-hop headers, and the ones the far side sets for itself.
fn carried(name: &HeaderName) -> bool {
    !matches!(
        name.as_str(),
        "host" | "content-length" | "connection" | "transfer-encoding" | "keep-alive" | "upgrade"
    )
}

// ---- The replica that is not leading ----------------------------------

/// A Lease request at the API. `None`: this store answers it itself.
/// Otherwise the leader's answer, or 503 if there is no leader to ask or
/// it did not answer (the request may or may not have been carried out,
/// as with any request that times out).
pub(crate) async fn lease_http(
    store: &Store,
    forwarded: bool,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &Bytes,
    cert: Option<&CertPrincipal>,
) -> Option<Response<Body>> {
    if forwarded {
        // Passed here as the leader; if that is no longer so, say so.
        return store.lease_gate().err().map(crate::api::error);
    }
    let (node, leader) = match store.lease_leader() {
        Ok(None) => return None,
        Ok(Some(to)) => to,
        Err(e) => return Some(crate::api::error(e)),
    };
    let call = Call::Http(HttpReq {
        method: method.as_str().to_string(),
        uri: uri
            .path_and_query()
            .map(|p| p.as_str())
            .unwrap_or(uri.path())
            .to_string(),
        headers: headers
            .iter()
            .filter(|(n, _)| carried(n))
            .map(|(n, v)| (n.as_str().to_string(), ByteBuf::from(v.as_bytes().to_vec())))
            .collect(),
        body: ByteBuf::from(body.to_vec()),
        cert: cert.map(|c| (c.name.to_string(), c.node, c.groups.to_vec())),
    });
    let answer = node.app_call_start(leader, enc(&call), TTL).await;
    let resp: HttpResp = match answer {
        Ok(Ok(b)) => match bincode::deserialize(&b) {
            Ok(r) => r,
            Err(e) => return Some(crate::api::error(unavailable(e))),
        },
        Ok(Err(e)) => {
            return Some(crate::api::error(unavailable(format_args!(
                "replica {leader} did not answer ({e})"
            ))))
        }
        Err(_) => return Some(crate::api::error(unavailable("this replica is stopping"))),
    };
    let mut out = Response::builder().status(resp.status);
    for (n, v) in &resp.headers {
        if let (Ok(n), Ok(v)) = (
            HeaderName::from_bytes(n.as_bytes()),
            HeaderValue::from_bytes(v),
        ) {
            out = out.header(n, v);
        }
    }
    Some(
        out.body(Body::from(resp.body.into_vec()))
            .unwrap_or_else(|e| crate::api::error(unavailable(e))),
    )
}

/// A request at the seam on a Lease key. `None`: this store answers it
/// itself. Otherwise the leader's response message, encoded, or the
/// status it failed with.
pub(crate) async fn lease_seam(
    store: &Store,
    req: SeamReq,
) -> Option<Result<Vec<u8>, tonic::Status>> {
    let no_leader =
        |why: String| tonic::Status::unavailable(format!("etcdserver: no leader ({why})"));
    let (node, leader) = match store.lease_leader() {
        Ok(None) => return None,
        Ok(Some(to)) => to,
        Err(e) => return Some(Err(no_leader(e.message))),
    };
    let answer = node
        .app_call_start(leader, enc(&Call::Seam(req)), TTL)
        .await;
    Some(match answer {
        Ok(Ok(b)) => match bincode::deserialize::<SeamResp>(&b) {
            Ok(Ok((rv, msg))) => {
                store.note_lease_rv(rv);
                Ok(msg.into_vec())
            }
            Ok(Err((code, msg))) => Err(tonic::Status::new(tonic::Code::from(code), msg)),
            Err(e) => Err(no_leader(e.to_string())),
        },
        // The write may have been carried out: what etcd says then.
        Ok(Err(e)) => Err(tonic::Status::unavailable(format!(
            "etcdserver: request timed out (replica {leader}: {e})"
        ))),
        Err(_) => Err(no_leader("this replica is stopping".into())),
    })
}

/// Open the leader's Lease watch; its frames are read with
/// [`lease_watch_frame`].
pub(crate) fn open_lease_watch(
    node: &karavel_repl::Node,
    leader: u64,
    ns: Option<&str>,
    from_rv: Option<u64>,
    principal: &Option<Arc<str>>,
) -> mpsc::Receiver<Vec<u8>> {
    let req = WatchReq {
        ns: ns.map(str::to_string),
        from_rv,
        principal: principal.as_ref().map(|p| p.to_string()),
    };
    node.app_stream(leader, enc(&req), TTL)
}

/// The events of one frame of a relayed watch. `Lagged`: the leader no
/// longer has the history asked for (the client lists again); `Closed`:
/// the watch is over (the client opens it again).
pub(crate) fn lease_watch_frame(frame: &[u8]) -> Result<Vec<Arc<Event>>, WatchErr> {
    match bincode::deserialize::<WatchFrame>(frame) {
        Ok(WatchFrame::Events(evs)) => Ok(evs
            .into_iter()
            .map(|e| {
                Arc::new(Event {
                    rv: e.rv,
                    ty: match e.ty {
                        0 => EventType::Added,
                        1 => EventType::Modified,
                        _ => EventType::Deleted,
                    },
                    obj: Store::lease_obj(
                        e.rv,
                        Bytes::from(e.json.into_vec()),
                        e.writer.map(Arc::from),
                    ),
                })
            })
            .collect()),
        Ok(WatchFrame::Gone) => Err(WatchErr::Lagged),
        Ok(WatchFrame::Ended) | Err(_) => Err(WatchErr::Closed),
    }
}

// ---- The leader ---------------------------------------------------------

fn http_serve(router: &axum::Router, store: &Store, h: HttpReq) -> HttpResp {
    let refuse = |e: ApiError| HttpResp {
        status: e.code,
        headers: vec![(
            "content-type".into(),
            ByteBuf::from(b"application/json".to_vec()),
        )],
        body: ByteBuf::from(
            serde_json::to_vec(&serde_json::json!({
                "kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Failure",
                "message": e.message, "reason": e.reason, "code": e.code,
            }))
            .unwrap_or_default(),
        ),
    };
    if let Err(e) = store.lease_gate() {
        return refuse(e);
    }
    let mut req = Request::builder().method(h.method.as_str()).uri(&h.uri);
    for (n, v) in &h.headers {
        req = req.header(n.as_str(), v.as_slice());
    }
    let mut req = match req.body(Body::from(h.body.into_vec())) {
        Ok(r) => r,
        Err(e) => return refuse(ApiError::bad_request(e.to_string())),
    };
    req.extensions_mut().insert(Forwarded);
    if let Some((name, node, groups)) = h.cert {
        req.extensions_mut().insert(CertPrincipal {
            name: Arc::from(name),
            node,
            groups: Arc::from(groups),
        });
    }
    let router = router.clone();
    tokio::runtime::Handle::current().block_on(async move {
        let resp = match router.oneshot(req).await {
            Ok(r) => r,
            Err(e) => match e {},
        };
        let status = resp.status().as_u16();
        let headers = resp
            .headers()
            .iter()
            .filter(|(n, _)| carried(n))
            .map(|(n, v)| (n.as_str().to_string(), ByteBuf::from(v.as_bytes().to_vec())))
            .collect();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap_or_default();
        HttpResp {
            status,
            headers,
            body: ByteBuf::from(body.to_vec()),
        }
    })
}

fn watch_serve(store: Arc<Store>, req: Vec<u8>) -> mpsc::Receiver<Vec<u8>> {
    let (tx, rx) = mpsc::channel::<Vec<u8>>(1024);
    tokio::runtime::Handle::current().spawn(async move {
        let Ok(req) = bincode::deserialize::<WatchReq>(&req) else {
            return;
        };
        let opened = store.lease_gate().and_then(|_| {
            store.lease_watch_from(
                req.ns.as_deref(),
                &Filter::default(),
                req.from_rv,
                req.principal.map(Arc::from),
            )
        });
        let (replay, mut events) = match opened {
            Ok(w) => w,
            Err(e) => {
                let f = if e.code == 410 {
                    WatchFrame::Gone
                } else {
                    WatchFrame::Ended
                };
                let _ = tx.send(enc(&f)).await;
                return;
            }
        };
        // The replay is the first frame even when it is empty: the
        // caller learns from it that the watch is open.
        let first = WatchFrame::Events(replay.iter().map(|e| wire(e)).collect());
        if tx.send(enc(&first)).await.is_err() {
            return;
        }
        let mut still_leading = tokio::time::interval(Duration::from_millis(250));
        loop {
            let frame = tokio::select! {
                _ = tx.closed() => return,
                _ = still_leading.tick() => {
                    if store.leading() {
                        continue;
                    }
                    WatchFrame::Ended
                }
                ev = events.recv() => match ev {
                    Ok(ev) => WatchFrame::Events(vec![wire(&ev)]),
                    Err(WatchErr::Lagged) => WatchFrame::Gone,
                    Err(WatchErr::Closed) => WatchFrame::Ended,
                },
            };
            let over = !matches!(frame, WatchFrame::Events(_));
            if tx.send(enc(&frame)).await.is_err() || over {
                return;
            }
        }
    });
    rx
}

/// Answer the Lease calls other replicas pass to this one while it
/// leads. Called once, by whoever starts a gateway on a replicated
/// store; a store that is not a replica has nothing to answer.
///
/// The handlers hold the store, and the store holds the node that holds
/// the handlers: a store this was called on lives as long as its
/// process, which is how a gateway uses one.
pub fn serve_replica_calls(store: &Arc<Store>) {
    let Some(node) = store.replica_node() else {
        return;
    };
    let router = crate::api::router(store.clone(), None);
    let seam: OnceLock<Headless> = OnceLock::new();
    let (s1, s2) = (store.clone(), store.clone());
    node.serve_app(
        Arc::new(move |req| match bincode::deserialize::<Call>(&req) {
            Ok(Call::Http(h)) => enc(&http_serve(&router, &s1, h)),
            Ok(Call::Seam(r)) => {
                let out: SeamResp = match s1.lease_gate() {
                    Err(e) => Err((
                        tonic::Code::Unavailable as i32,
                        format!("etcdserver: no leader ({})", e.message),
                    )),
                    Ok(()) => {
                        let seam = seam.get_or_init(|| Headless::new(s1.clone()));
                        tokio::runtime::Handle::current()
                            .block_on(seam.run(r))
                            .map(|msg| (s1.lease_rv(), ByteBuf::from(msg)))
                            .map_err(|s| (s.code() as i32, s.message().to_string()))
                    }
                };
                enc(&out)
            }
            Err(_) => Vec::new(),
        }),
        Arc::new(move |req| watch_serve(s2.clone(), req)),
    );
}
