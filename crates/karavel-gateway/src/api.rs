//! HTTP surface: the kubelet/kwok subset of the Kubernetes REST API over the
//! store, JSON encoding only in Phase 0. Routes are generated from
//! `store::KINDS`; anything else is a logged 404 so that what a stock client
//! needs beyond the whitelist is discovered by running it, not guessed.

use crate::selector::{FieldSelector, LabelSelector};
use crate::store::{
    ApiError, Event, EventType, Filter, Obj, Store, WatchErr, EVENT, KINDS, LEASE, NODE, POD,
};
use axum::body::Body;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{header, HeaderMap, Method, Response, StatusCode};
use axum::routing::{any, get};
use axum::Router;
use bytes::{BufMut, Bytes, BytesMut};
use serde::Deserialize;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy)]
struct KindIdx(usize);

/// Principal from a verified client certificate, inserted per connection
/// by the TLS listener (`tls.rs`).
#[derive(Clone, Debug)]
pub struct CertPrincipal {
    pub name: Arc<str>,
    /// In the `system:nodes` organization: a kubelet or a kwok process.
    pub node: bool,
    /// The certificate's organizations: the caller's groups.
    pub groups: Arc<[String]>,
}

/// Router state: the store, and the north-door proxy when the gateway
/// fronts a kube-apiserver.
#[derive(Clone)]
pub struct AppState {
    pub store: Arc<Store>,
    pub proxy: Option<Arc<crate::proxy::Proxy>>,
}

impl axum::extract::FromRef<AppState> for Arc<Store> {
    fn from_ref(s: &AppState) -> Arc<Store> {
        s.store.clone()
    }
}

/// Bearer-token requests seen, for the harness (process-wide is fine).
pub static AUTHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[derive(Deserialize, Default, Debug)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct ListQuery {
    watch: Option<String>,
    resource_version: Option<String>,
    resource_version_match: Option<String>,
    label_selector: Option<String>,
    field_selector: Option<String>,
    limit: Option<u64>,
    #[serde(rename = "continue")]
    cont: Option<String>,
    timeout_seconds: Option<u64>,
    allow_watch_bookmarks: Option<String>,
    send_initial_events: Option<String>,
    /// deletecollection only.
    grace_period_seconds: Option<i64>,
}

/// This store's place in its cluster, for operators and the test
/// harness: who it thinks leads, whether it is acting as leader, how far
/// it has applied. Answered from local state without a quorum round, so
/// a replica cut off from the others still answers (and may be wrong
/// about who leads; `leading` is the one that is checked against a
/// quorum).
async fn replica_status(State(store): State<Arc<Store>>) -> Response<Body> {
    replica_json(&store)
}

fn replica_json(store: &Store) -> Response<Body> {
    let body = match store.replica_node() {
        None => {
            serde_json::json!({"replicated": false, "leading": true, "resourceVersion": store.current_rv()})
        }
        Some(n) => {
            let st = n.status();
            serde_json::json!({
                "replicated": true, "id": st.id, "leader": st.leader, "leading": store.leading(),
                "term": st.term, "lastLogIndex": st.last_log_index, "committedIndex": st.committed_index,
                "appliedLogIndex": st.applied_log_index, "snapshotLogIndex": st.snapshot_log_index,
                "purgedLogIndex": st.purged_log_index, "resourceVersion": st.applied,
                "voters": n.members().voters, "learners": n.members().learners,
                "checks": st.checks, "checksCompared": st.checks_compared,
                "lastCheck": st.last_check.map(|c| serde_json::json!({
                    "logIndex": c.at, "resourceVersion": c.index,
                    "checksum": format!("{:032x}", c.digest),
                })),
            })
        }
    };
    Response::builder()
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

/// Who may change the cluster's membership: on the plain-HTTP door,
/// anyone who can reach it (the harness door, where nothing is
/// restricted); with a client certificate, a cluster admin
/// (`system:masters`), which a node's identity never is.
fn may_change_members(cert: Option<&CertPrincipal>) -> Result<(), ApiError> {
    match cert {
        Some(c) if !c.groups.iter().any(|g| g == "system:masters") => Err(ApiError {
            code: 403,
            reason: "Forbidden",
            message: format!("{} may not change the cluster's replicas", c.name),
        }),
        _ => Ok(()),
    }
}

fn member_result(
    r: Result<Result<(), karavel_repl::MemberError>, tokio::task::JoinError>,
    store: &Store,
) -> Response<Body> {
    use karavel_repl::MemberError;
    match r {
        Ok(Ok(())) => replica_json(store),
        Ok(Err(e @ MemberError::NotLeader(_))) => error(ApiError::unavailable(e.to_string())),
        Ok(Err(MemberError::Refused(e))) => error(ApiError::conflict(e)),
        Err(e) => error(ApiError::internal(e.to_string())),
    }
}

#[derive(Deserialize)]
struct NewReplica {
    id: u64,
    addr: String,
}

/// `POST /karavel/replicas {"id": 4, "addr": "host:port"}` on the
/// leader: add a replica that was started with `--raft-join`. Answers
/// once it has been sent the state and votes.
async fn add_replica(
    State(store): State<Arc<Store>>,
    cert: Option<Extension<CertPrincipal>>,
    body: Bytes,
) -> Response<Body> {
    if let Err(e) = may_change_members(cert.as_deref()) {
        return error(e);
    }
    let Some(node) = store.replica_node().cloned() else {
        return error(ApiError::bad_request("this store is not replicated".into()));
    };
    let new: NewReplica = match serde_json::from_slice(&body) {
        Ok(n) => n,
        Err(e) => return error(ApiError::bad_request(format!("{{id, addr}}: {e}"))),
    };
    let r = tokio::task::spawn_blocking(move || node.add_replica(new.id, &new.addr)).await;
    member_result(r, &store)
}

/// `DELETE /karavel/replicas/<id>` on the leader: remove a replica (the
/// leader too, which then hands over). Its process is the caller's to
/// stop.
async fn remove_replica(
    State(store): State<Arc<Store>>,
    cert: Option<Extension<CertPrincipal>>,
    Path(id): Path<u64>,
) -> Response<Body> {
    if let Err(e) = may_change_members(cert.as_deref()) {
        return error(e);
    }
    let Some(node) = store.replica_node().cloned() else {
        return error(ApiError::bad_request("this store is not replicated".into()));
    };
    let r = tokio::task::spawn_blocking(move || node.remove_replica(id)).await;
    member_result(r, &store)
}

/// `POST /api/v1/namespaces/<ns>/pods/<name>/binding`: how a scheduler
/// other than the gateway's own assigns a pod to a node (a pod naming
/// another `schedulerName` is left to it). The body is a `Binding`
/// whose `target.name` is the node. As upstream: 201 with a Success
/// status, 409 if the pod already has a node, 404 if there is no such
/// pod; the node is not checked to exist. Served here only when the
/// gateway stands alone; with a north door the apiserver has it.
async fn binding(
    State(store): State<Arc<Store>>,
    cert: Option<Extension<CertPrincipal>>,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    store.stats.requests.fetch_add(1, Relaxed);
    if cert.as_deref().is_some_and(|c| c.node) {
        return error(ApiError {
            code: 403,
            reason: "Forbidden",
            message: "a node may not bind pods".into(),
        });
    }
    let ns = params.get("ns").cloned().unwrap_or_default();
    let name = params.get("name").cloned().unwrap_or_default();
    let target = if is_protobuf(&headers) {
        use prost::Message;
        crate::proto::open_envelope(&body)
            .ok()
            .and_then(|(_, _, raw)| {
                karavel_k8s_proto::k8s::io::api::core::v1::Binding::decode(raw.as_slice()).ok()
            })
            .and_then(|b| b.target.and_then(|t| t.name))
    } else {
        serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|v| v["target"]["name"].as_str().map(str::to_string))
    };
    let Some(node) = target.filter(|n| !n.is_empty()) else {
        return error(ApiError::bad_request(
            "a Binding names its node in target.name".into(),
        ));
    };
    let Some(pod) = store.get(POD, &ns, &name) else {
        return error(ApiError::not_found(&format!("pods \"{name}\"")));
    };
    if !pod.meta.node_name.is_empty() {
        return error(ApiError::conflict(format!(
            "pod {name} is already assigned to node \"{}\"",
            pod.meta.node_name
        )));
    }
    let bind = crate::store::Bind {
        ns,
        name: name.clone(),
        node,
        expected_rv: pod.rv,
    };
    let s = store.clone();
    let done = tokio::task::spawn_blocking(move || s.bind_pods(&[bind]).pop()).await;
    match done {
        Ok(Some(Ok(_))) => json_response(
            StatusCode::CREATED,
            Bytes::from(
                serde_json::json!({"kind": "Status", "apiVersion": "v1", "metadata": {}, "status": "Success", "code": 201})
                    .to_string(),
            ),
        ),
        // The pod changed under the binding: another scheduler, or a
        // delete. The scheduler looks again.
        Ok(Some(Err(karavel_core::state::ApplyError::NotFound))) => {
            error(ApiError::not_found(&format!("pods \"{name}\"")))
        }
        Ok(Some(Err(karavel_core::state::ApplyError::Unavailable(why)))) => {
            error(ApiError::unavailable(why.into()))
        }
        _ => error(ApiError::conflict(format!(
            "Operation cannot be fulfilled on pods/binding \"{name}\": the pod changed; try again"
        ))),
    }
}

pub fn router(store: Arc<Store>, proxy: Option<Arc<crate::proxy::Proxy>>) -> Router {
    let mut r = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(|| async { "ok" }))
        .route("/livez", get(|| async { "ok" }))
        .route("/karavel/replica", get(replica_status))
        .route("/karavel/replicas", axum::routing::post(add_replica))
        .route(
            "/karavel/replicas/{id}",
            axum::routing::delete(remove_replica),
        );
    // With a north door behind the gateway, discovery and everything the
    // gateway does not serve come from the apiserver, which knows the
    // whole API; alone, the gateway describes its own subset and answers
    // a TokenRequest with a placeholder so projected tokens mount.
    if proxy.is_none() {
        r = r
            .route("/version", get(version))
            .route("/api", get(api_versions))
            .route("/apis", get(api_groups))
            .route(
                "/api/v1/namespaces/{ns}/serviceaccounts/{name}/token",
                axum::routing::post(sa_token),
            )
            .route(
                "/api/v1/namespaces/{ns}/pods/{name}/binding",
                axum::routing::post(binding),
            );
    }
    // The opaque kind (the north door's catch-all) has no prefix and no
    // routes: it is not part of the API this server speaks.
    let served = || {
        KINDS
            .iter()
            .enumerate()
            .filter(|(_, k)| !k.prefix.is_empty())
    };
    let mut prefixes: Vec<&'static str> = served().map(|(_, k)| k.prefix).collect();
    prefixes.sort();
    prefixes.dedup();
    if proxy.is_none() {
        for p in prefixes {
            r = r.route(p, get(move || async move { group_resources(p) }));
        }
    }
    for (i, k) in served() {
        let p = k.prefix;
        let pl = k.plural;
        let sub = if k.namespaced {
            Router::new()
                .route(&format!("{p}/{pl}"), any(collection))
                .route(&format!("{p}/namespaces/{{ns}}/{pl}"), any(collection))
                .route(&format!("{p}/namespaces/{{ns}}/{pl}/{{name}}"), any(item))
                .route(
                    &format!("{p}/namespaces/{{ns}}/{pl}/{{name}}/status"),
                    any(status),
                )
        } else {
            Router::new()
                .route(&format!("{p}/{pl}"), any(collection))
                .route(&format!("{p}/{pl}/{{name}}"), any(item))
                .route(&format!("{p}/{pl}/{{name}}/status"), any(status))
        };
        r = r.merge(sub.layer(Extension(KindIdx(i))));
    }
    let r = if proxy.is_some() {
        r.fallback(forward)
    } else {
        r.fallback(unknown)
    };
    r.with_state(AppState { store, proxy })
}

/// Everything the gateway does not serve goes to the apiserver as the
/// caller (`proxy.rs`).
async fn forward(
    State(st): State<AppState>,
    cert: Option<Extension<CertPrincipal>>,
    req: axum::http::Request<Body>,
) -> Response<Body> {
    st.store.stats.requests.fetch_add(1, Relaxed);
    let proxy = st.proxy.as_ref().expect("forward only routes with a proxy");
    proxy.forward(req, cert.as_ref().map(|c| &c.0)).await
}

/// A running server. `stop` tears the runtime down at once, connections
/// included, the way a process restart would.
pub struct ServerHandle {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    join: Option<std::thread::JoinHandle<()>>,
}

impl ServerHandle {
    pub fn new(
        name: &str,
        workers: usize,
        serve: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> ServerHandle {
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let join = std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .thread_name("gw-worker")
                    .worker_threads(workers.max(1))
                    .enable_all()
                    .build()
                    .expect("tokio runtime");
                rt.block_on(async move {
                    tokio::select! {
                        _ = serve => {}
                        _ = stop_rx => {}
                    }
                });
                rt.shutdown_background();
            })
            .expect("spawn gateway thread");
        ServerHandle {
            stop: Some(stop_tx),
            join: Some(join),
        }
    }

    pub fn stop(mut self) {
        if let Some(s) = self.stop.take() {
            let _ = s.send(());
        }
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }

    pub fn join(mut self) {
        if let Some(j) = self.join.take() {
            let _ = j.join();
        }
    }
}

/// Run the gateway on its own tokio runtime in a new thread.
pub fn spawn_server(addr: std::net::SocketAddr, store: Arc<Store>, workers: usize) -> ServerHandle {
    // Bind here so a port in use fails the caller, not a thread.
    let std_listener =
        std::net::TcpListener::bind(addr).unwrap_or_else(|e| panic!("bind {addr}: {e}"));
    std_listener.set_nonblocking(true).expect("nonblocking");
    ServerHandle::new("gateway", workers, async move {
        let listener = tokio::net::TcpListener::from_std(std_listener).expect("listener");
        axum::serve(listener, router(store, None))
            .await
            .expect("serve");
    })
}

fn json_response(code: StatusCode, body: Bytes) -> Response<Body> {
    Response::builder()
        .status(code)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap()
}

fn status_body(code: u16, reason: &str, message: &str) -> Bytes {
    let v = serde_json::json!({
        "kind": "Status", "apiVersion": "v1", "metadata": {},
        "status": "Failure", "message": message, "reason": reason, "code": code,
    });
    Bytes::from(serde_json::to_vec(&v).unwrap())
}

pub(crate) fn error(e: ApiError) -> Response<Body> {
    let mut r = json_response(
        StatusCode::from_u16(e.code).unwrap(),
        status_body(e.code, e.reason, &e.message),
    );
    // Unavailable is "not now": no leader yet, or a leader change under
    // the request. client-go retries a 5xx by itself only when the
    // answer says when (`Retry-After`), which is also how the apiserver
    // answers while it cannot serve; without it every kubelet and
    // controller surfaces the error instead of waiting out an election.
    if e.code == 503 {
        r.headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    }
    r
}

fn parse_filter(q: &ListQuery, k: usize) -> Result<Filter, ApiError> {
    let labels = match q.label_selector.as_deref() {
        Some(s) if !s.is_empty() => Some(LabelSelector::parse(s).map_err(ApiError::bad_request)?),
        _ => None,
    };
    let fields = match q.field_selector.as_deref() {
        Some(s) if !s.is_empty() => Some(FieldSelector::parse(s).map_err(ApiError::bad_request)?),
        _ => None,
    };
    // A field the kind does not have is an error, as upstream: a client
    // that selects by it must not be handed everything instead.
    let kind = &KINDS[k];
    if let Some(bad) = fields.as_ref().and_then(|f| {
        f.paths()
            .find(|p| !crate::selector::fields_of(kind.kind).contains(p))
    }) {
        return Err(ApiError::bad_request(format!(
            "\"{bad}\" is not a known field selector: only \"metadata.name\", \"metadata.namespace\"{}",
            crate::selector::fields_of(kind.kind)
                .iter()
                .map(|f| format!(", \"{f}\""))
                .collect::<String>()
        )));
    }
    Ok(Filter { labels, fields })
}

/// Request bodies are JSON (kwok) or Kubernetes protobuf (kubelet).
/// A request body as sent: protobuf stays protobuf until a handler needs
/// JSON, so Pod and Node creates from kubelet never see JSON.
enum Payload {
    Json(Value),
    Proto {
        api_version: String,
        kind: String,
        raw: Vec<u8>,
    },
}

fn parse_payload(headers: &HeaderMap, body: &Bytes) -> Result<Payload, ApiError> {
    if is_protobuf(headers) {
        PROTOBUF_BODIES.fetch_add(1, Relaxed);
        let (api_version, kind, raw) = crate::proto::open_envelope(body)
            .map_err(|e| ApiError::bad_request(format!("invalid protobuf body: {e}")))?;
        return Ok(Payload::Proto {
            api_version,
            kind,
            raw,
        });
    }
    match serde_json::from_slice::<Value>(body) {
        Ok(v) if v.is_object() => Ok(Payload::Json(v)),
        Ok(_) => Err(ApiError::bad_request("invalid body: not an object".into())),
        Err(e) => Err(ApiError::bad_request(format!("invalid body: {e}"))),
    }
}

fn parse_body(headers: &HeaderMap, body: &Bytes) -> Result<Value, ApiError> {
    match parse_payload(headers, body)? {
        Payload::Json(v) => Ok(v),
        Payload::Proto {
            api_version,
            kind,
            raw,
        } => crate::proto::decode_object(&api_version, &kind, &raw)
            .map_err(|e| ApiError::bad_request(format!("invalid protobuf body: {e}"))),
    }
}

/// Whether the client takes protobuf back (kubelet: `Accept:
/// application/vnd.kubernetes.protobuf,application/json`).
fn accepts_proto(headers: &HeaderMap) -> bool {
    headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains(crate::proto::CONTENT_TYPE))
}

/// Protobuf responses served from arena bytes, for the harness.
pub static PROTOBUF_RESPONSES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn proto_response(code: StatusCode, content_type: &'static str, body: Vec<u8>) -> Response<Body> {
    PROTOBUF_RESPONSES.fetch_add(1, Relaxed);
    Response::builder()
        .status(code)
        .header(header::CONTENT_TYPE, content_type)
        .body(Body::from(body))
        .unwrap()
}

/// One object, in the format the client asked for: the stored protobuf
/// with the version merged in when it accepts protobuf, else JSON.
fn respond(headers: &HeaderMap, code: StatusCode, k: usize, obj: &Obj) -> Response<Body> {
    if accepts_proto(headers) {
        if let Some(raw) = obj.proto() {
            let kind = &KINDS[k];
            return proto_response(
                code,
                crate::proto::CONTENT_TYPE,
                crate::proto::envelope(kind.api_version, kind.kind, &raw),
            );
        }
    }
    json_response(code, obj.json())
}

fn is_protobuf(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.starts_with(crate::proto::CONTENT_TYPE))
}

/// Protobuf request bodies decoded, for the harness.
pub static PROTOBUF_BODIES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// The caller's identity: a verified client certificate's common name,
/// else a bearer token, else the `Impersonate-User` header, which is the
/// only identity client-go sends over plain HTTP (it withholds tokens and
/// basic auth unless the scheme is https).
fn principal(headers: &HeaderMap, cert: Option<&CertPrincipal>) -> Option<Arc<str>> {
    if let Some(c) = cert {
        AUTHED.fetch_add(1, Relaxed);
        return Some(c.name.clone());
    }
    if let Some(v) = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
    {
        if let Some(tok) = v
            .strip_prefix("Bearer ")
            .or_else(|| v.strip_prefix("bearer "))
        {
            AUTHED.fetch_add(1, Relaxed);
            return Some(Arc::from(tok.trim()));
        }
    }
    let u = headers.get("impersonate-user")?.to_str().ok()?;
    AUTHED.fetch_add(1, Relaxed);
    Some(Arc::from(u.trim()))
}

/// Whether the request's identity is a node's: a `system:nodes` cert, or
/// the plain-HTTP identities (bearer token, impersonation) that only the
/// node harnesses use. Decides whether a Lease watch is routed (§6b).
fn node_identity(headers: &HeaderMap, cert: Option<&CertPrincipal>) -> bool {
    match cert {
        Some(c) => c.node,
        None => {
            headers.contains_key(header::AUTHORIZATION) || headers.contains_key("impersonate-user")
        }
    }
}

/// The kubelet-shaped certificate identity of the request, if any: the
/// node authorizer applies to it (`nodeauth.rs`).
fn node_subject(cert: Option<&CertPrincipal>) -> Option<&str> {
    let c = cert?;
    crate::nodeauth::node_of(&c.name, c.node)
}

/// Authorize a node's request; `None` when allowed or not a node's.
fn node_forbids(
    store: &Store,
    cert: Option<&CertPrincipal>,
    r: &crate::nodeauth::Req,
) -> Option<Response<Body>> {
    let node = node_subject(cert)?;
    match crate::nodeauth::authorize(store, node, r) {
        Ok(()) => None,
        Err(e) => {
            store.stats.forbidden.fetch_add(1, Relaxed);
            Some(error(e))
        }
    }
}

fn is_true(s: &Option<String>) -> bool {
    matches!(s.as_deref(), Some("true") | Some("1"))
}

async fn version() -> Response<Body> {
    json_response(
        StatusCode::OK,
        Bytes::from_static(
            br#"{"major":"1","minor":"37","gitVersion":"v1.37.1-karavel","platform":"linux/amd64"}"#,
        ),
    )
}

async fn api_versions() -> Response<Body> {
    json_response(
        StatusCode::OK,
        Bytes::from_static(
            br#"{"kind":"APIVersions","versions":["v1"],"serverAddressByClientCIDRs":[]}"#,
        ),
    )
}

/// Group and version of a kind's URL prefix: `/apis/<group>/<version>`.
fn group_version(prefix: &str) -> (String, String) {
    match prefix.strip_prefix("/apis/") {
        Some(rest) => {
            let (g, v) = rest.split_once('/').unwrap_or((rest, "v1"));
            (g.to_string(), v.to_string())
        }
        None => (String::new(), "v1".to_string()),
    }
}

async fn api_groups() -> Response<Body> {
    let mut groups: Vec<Value> = Vec::new();
    for k in KINDS.iter().filter(|k| !k.prefix.is_empty()) {
        let (g, v) = group_version(k.prefix);
        if g.is_empty() || groups.iter().any(|x| x["name"] == g) {
            continue;
        }
        let gv = format!("{g}/{v}");
        groups.push(serde_json::json!({
            "name": g,
            "versions": [{"groupVersion": gv, "version": v}],
            "preferredVersion": {"groupVersion": gv, "version": v},
        }));
    }
    let v = serde_json::json!({"kind": "APIGroupList", "apiVersion": "v1", "groups": groups});
    json_response(StatusCode::OK, Bytes::from(serde_json::to_vec(&v).unwrap()))
}

fn group_resources(prefix: &str) -> Response<Body> {
    let (g, ver) = group_version(prefix);
    let gv = if g.is_empty() {
        ver
    } else {
        format!("{g}/{ver}")
    };
    let resources: Vec<Value> = KINDS
        .iter()
        .filter(|k| k.prefix == prefix)
        .map(|k| {
            serde_json::json!({
                "name": k.plural, "singularName": k.kind.to_lowercase(), "namespaced": k.namespaced,
                "kind": k.kind, "verbs": ["create","delete","get","list","patch","update","watch"],
            })
        })
        .collect();
    let v = serde_json::json!({
        "kind": "APIResourceList", "apiVersion": "v1", "groupVersion": gv, "resources": resources,
    });
    json_response(StatusCode::OK, Bytes::from(serde_json::to_vec(&v).unwrap()))
}

/// `serviceaccounts/{name}/token`: a TokenRequest. In the design this is
/// proxied to the north door (§6b); Phase 0 answers with a placeholder
/// token so pods with projected tokens can start. Not a credential.
async fn sa_token(
    State(store): State<Arc<Store>>,
    Path(params): Path<HashMap<String, String>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    store.stats.requests.fetch_add(1, Relaxed);
    let ns = params.get("ns").cloned().unwrap_or_default();
    let name = params.get("name").cloned().unwrap_or_default();
    let req = parse_body(&headers, &body).unwrap_or(Value::Null);
    let exp = req["spec"]["expirationSeconds"].as_i64().unwrap_or(3600);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0);
    let v = serde_json::json!({
        "kind": "TokenRequest", "apiVersion": "authentication.k8s.io/v1",
        "metadata": {"name": name, "namespace": ns, "creationTimestamp": crate::proto::rfc3339(now, 0, 0)},
        "spec": req["spec"],
        "status": {
            "token": format!("karavel-phase0-placeholder.{ns}.{name}"),
            "expirationTimestamp": crate::proto::rfc3339(now + exp, 0, 0),
        },
    });
    json_response(
        StatusCode::CREATED,
        Bytes::from(serde_json::to_vec(&v).unwrap()),
    )
}

async fn unknown(
    State(store): State<Arc<Store>>,
    method: Method,
    uri: axum::http::Uri,
) -> Response<Body> {
    store.stats.unknown_routes.fetch_add(1, Relaxed);
    let key = format!("{method} {}", uri.path());
    if store.stats.unknown.lock().unwrap().insert(key.clone()) {
        eprintln!("gateway: unhandled route {key}");
    }
    json_response(
        StatusCode::NOT_FOUND,
        status_body(
            404,
            "NotFound",
            &format!("the server could not find the requested resource ({key})"),
        ),
    )
}

#[allow(clippy::too_many_arguments)] // axum extractors, one per request part
async fn collection(
    State(store): State<Arc<Store>>,
    Extension(KindIdx(k)): Extension<KindIdx>,
    cert: Option<Extension<CertPrincipal>>,
    forwarded: Option<Extension<crate::forward::Forwarded>>,
    Path(params): Path<HashMap<String, String>>,
    Query(q): Query<ListQuery>,
    uri: axum::http::Uri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    store.stats.requests.fetch_add(1, Relaxed);
    // Leases are the leader's: anywhere else the request goes to it. A
    // watch is relayed further in, as a stream (`Store::lease_watch`).
    if k == LEASE && !(method == Method::GET && is_true(&q.watch)) {
        let fwd = forwarded.is_some();
        let c = cert.as_deref();
        if let Some(r) =
            crate::forward::lease_http(&store, fwd, &method, &uri, &headers, &body, c).await
        {
            return r;
        }
    }
    let ns = params.get("ns").cloned();
    match method {
        Method::GET => {
            let filter = match parse_filter(&q, k) {
                Ok(f) => f,
                Err(e) => return error(e),
            };
            if let Some(r) = node_forbids(
                &store,
                cert.as_deref(),
                &crate::nodeauth::Req {
                    kind: k,
                    verb: if is_true(&q.watch) {
                        crate::nodeauth::Verb::Watch
                    } else {
                        crate::nodeauth::Verb::List
                    },
                    status: false,
                    ns: ns.as_deref().unwrap_or(""),
                    name: "",
                    filter: Some(&filter),
                    body: None,
                },
            ) {
                return r;
            }
            // A list or a watch without a resourceVersion is "as of
            // now", and on a replica now is the cluster's, not this
            // copy's; one at a version waits for this copy to reach it.
            // `resourceVersion=0` is "whatever you have".
            let barrier = match q.resource_version.as_deref() {
                None | Some("") => store.read_barrier().await,
                Some(v) => match v.parse::<u64>() {
                    Ok(v) if v > 0 => store.read_barrier_at(v).await,
                    _ => Ok(()),
                },
            };
            if let Err(e) = barrier {
                return error(e);
            }
            if is_true(&q.watch) {
                watch(
                    store,
                    k,
                    ns,
                    filter,
                    &q,
                    principal(&headers, cert.as_deref()),
                    node_identity(&headers, cert.as_deref()),
                    accepts_proto(&headers) && k != LEASE,
                )
            } else {
                // `Exact`: that version's state or nothing. The store
                // keeps one state, so only its own version can be had.
                let exact = match q.resource_version_match.as_deref() {
                    None | Some("") | Some("NotOlderThan") => None,
                    Some("Exact") => match q
                        .resource_version
                        .as_deref()
                        .and_then(|v| v.parse::<u64>().ok())
                    {
                        Some(v) if v > 0 => Some(v),
                        _ => {
                            return error(ApiError::bad_request(
                                "resourceVersionMatch=Exact needs a resourceVersion".into(),
                            ))
                        }
                    },
                    Some(other) => {
                        return error(ApiError::bad_request(format!(
                            "resourceVersionMatch {other:?}: Exact or NotOlderThan"
                        )))
                    }
                };
                list(&store, &headers, k, ns.as_deref(), &filter, exact)
            }
        }
        Method::POST => {
            if !json_content(&headers) {
                return unsupported_media(&headers);
            }
            let payload = match parse_payload(&headers, &body) {
                Ok(p) => p,
                Err(e) => return error(e),
            };
            let urlns = ns.as_deref().unwrap_or("");
            if node_subject(cert.as_deref()).is_some() {
                // The authorizer needs the object: decode a protobuf body
                // for the check alone (a node creates few objects).
                let decoded = match &payload {
                    Payload::Json(v) => Some(v.clone()),
                    Payload::Proto {
                        api_version,
                        kind,
                        raw,
                    } => crate::proto::decode_object(api_version, kind, raw).ok(),
                };
                if let Some(r) = node_forbids(
                    &store,
                    cert.as_deref(),
                    &crate::nodeauth::Req {
                        kind: k,
                        verb: crate::nodeauth::Verb::Create,
                        status: false,
                        ns: urlns,
                        name: "",
                        filter: None,
                        body: decoded.as_ref(),
                    },
                ) {
                    return r;
                }
            }
            let created = match payload {
                Payload::Proto { raw, .. } if k == POD || k == NODE => {
                    store.create_proto(k, urlns, &raw).await
                }
                Payload::Proto {
                    api_version,
                    kind,
                    raw,
                } => match crate::proto::decode_object(&api_version, &kind, &raw) {
                    Ok(v) => {
                        store
                            .create_as(k, urlns, v, principal(&headers, cert.as_deref()))
                            .await
                    }
                    Err(e) => Err(ApiError::bad_request(format!("invalid protobuf body: {e}"))),
                },
                Payload::Json(v) => {
                    store
                        .create_as(k, urlns, v, principal(&headers, cert.as_deref()))
                        .await
                }
            };
            match created {
                Ok(obj) => {
                    note_write(&store, k);
                    respond(&headers, StatusCode::CREATED, k, &obj)
                }
                Err(e) => error(e),
            }
        }
        // deletecollection: what kubelet does for its ResourceSlices at
        // startup (`spec.nodeName` field selector). Deletes every match
        // and returns them as a list, as upstream.
        Method::DELETE => {
            let filter = match parse_filter(&q, k) {
                Ok(f) => f,
                Err(e) => return error(e),
            };
            if let Some(r) = node_forbids(
                &store,
                cert.as_deref(),
                &crate::nodeauth::Req {
                    kind: k,
                    verb: crate::nodeauth::Verb::DeleteCollection,
                    status: false,
                    ns: ns.as_deref().unwrap_or(""),
                    name: "",
                    filter: Some(&filter),
                    body: None,
                },
            ) {
                return r;
            }
            let grace = q
                .grace_period_seconds
                .or_else(|| grace_period("", &headers, &body));
            let (_, items) = store.list(k, ns.as_deref(), &filter);
            let mut deleted = Vec::with_capacity(items.len());
            for o in items {
                if let Ok(d) = store
                    .delete(k, &o.meta.namespace, &o.meta.name, grace)
                    .await
                {
                    deleted.push(d);
                }
            }
            list_response(&headers, k, store.current_rv(), &deleted)
        }
        _ => error(ApiError {
            code: 405,
            reason: "MethodNotAllowed",
            message: format!("{method} not allowed on collection"),
        }),
    }
}

fn json_content(headers: &HeaderMap) -> bool {
    match headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
    {
        None => true,
        Some(ct) => {
            ct.starts_with("application/json")
                || ct.contains("+json")
                || ct.starts_with(crate::proto::CONTENT_TYPE)
        }
    }
}

fn unsupported_media(headers: &HeaderMap) -> Response<Body> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    json_response(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        status_body(
            415,
            "UnsupportedMediaType",
            &format!("content type {ct} not supported in Phase 0 (JSON only)"),
        ),
    )
}

fn note_write(store: &Store, k: usize) {
    match k {
        LEASE => store.stats.lease_writes.fetch_add(1, Relaxed),
        EVENT => store.stats.events_created.fetch_add(1, Relaxed),
        _ => 0,
    };
}

fn list(
    store: &Store,
    headers: &HeaderMap,
    k: usize,
    ns: Option<&str>,
    filter: &Filter,
    exact: Option<u64>,
) -> Response<Body> {
    store.stats.lists.fetch_add(1, Relaxed);
    let (rv, items) = store.list(k, ns, filter);
    match exact {
        Some(want) if want < rv => error(ApiError::gone(format!(
            "too old resource version: {want} ({rv})"
        ))),
        Some(want) if want > rv => error(ApiError {
            code: 504,
            reason: "Timeout",
            message: format!("Too large resource version: {want}, current: {rv}"),
        }),
        _ => list_response(headers, k, rv, &items),
    }
}

fn list_response(headers: &HeaderMap, k: usize, rv: u64, items: &[Arc<Obj>]) -> Response<Body> {
    let kind = &KINDS[k];
    if accepts_proto(headers) && k != LEASE {
        let raw = crate::proto::list_message(
            rv,
            items.iter().filter_map(|o| o.proto().map(|b| b.to_vec())),
        );
        return proto_response(
            StatusCode::OK,
            crate::proto::CONTENT_TYPE,
            crate::proto::envelope(kind.api_version, &format!("{}List", kind.kind), &raw),
        );
    }
    let jsons: Vec<Bytes> = items.iter().map(|o| o.json()).collect();
    let mut out = BytesMut::with_capacity(128 + jsons.iter().map(|j| j.len() + 1).sum::<usize>());
    out.put_slice(
        format!(
            r#"{{"kind":"{}List","apiVersion":"{}","metadata":{{"resourceVersion":"{}"}},"items":["#,
            kind.kind, kind.api_version, rv
        )
        .as_bytes(),
    );
    for (i, j) in jsons.iter().enumerate() {
        if i > 0 {
            out.put_u8(b',');
        }
        out.put_slice(j);
    }
    out.put_slice(b"]}");
    json_response(StatusCode::OK, out.freeze())
}

fn encode_event(ty: EventType, obj: &Obj) -> Bytes {
    let json = obj.json();
    let mut b = BytesMut::with_capacity(json.len() + 32);
    b.put_slice(b"{\"type\":\"");
    b.put_slice(ty.as_str().as_bytes());
    b.put_slice(b"\",\"object\":");
    b.put_slice(&json);
    b.put_slice(b"}\n");
    b.freeze()
}

/// One watch event in the stream's framing: a protobuf `WatchEvent` frame
/// around the enveloped arena bytes, or a JSON line.
fn encode_frame(proto_stream: bool, k: usize, ty: EventType, obj: &Obj) -> Bytes {
    if proto_stream {
        if let Some(raw) = obj.proto() {
            let kind = &KINDS[k];
            let env = crate::proto::envelope(kind.api_version, kind.kind, &raw);
            return Bytes::from(crate::proto::watch_frame(ty.as_str(), &env));
        }
    }
    encode_event(ty, obj)
}

/// How often a watch that asked for bookmarks is sent one while it
/// runs (upstream's cacher: about a minute); one more goes out as the
/// watch reaches its timeout, so the client that reconnects does so from
/// where the server was, not from its last event.
const BOOKMARK_EVERY: Duration = Duration::from_secs(60);

/// A BOOKMARK event: an object of the kind with nothing but the version
/// the watch has been served up to. `end` marks the bookmark that closes
/// the initial events of a streaming list (`sendInitialEvents`).
fn bookmark_frame(proto_stream: bool, k: usize, rv: u64, end: bool) -> Bytes {
    let kind = &KINDS[k];
    let mut obj = serde_json::json!({
        "kind": kind.kind, "apiVersion": kind.api_version,
        "metadata": {"resourceVersion": rv.to_string()},
    });
    if end {
        obj["metadata"]["annotations"] = serde_json::json!({"k8s.io/initial-events-end": "true"});
    }
    if proto_stream {
        if let Ok(raw) = crate::proto::encode(kind.api_version, kind.kind, &obj) {
            let env = crate::proto::envelope(kind.api_version, kind.kind, &raw);
            return Bytes::from(crate::proto::watch_frame("BOOKMARK", &env));
        }
    }
    Bytes::from(format!("{{\"type\":\"BOOKMARK\",\"object\":{obj}}}\n"))
}

fn error_frame(proto_stream: bool, code: u16, reason: &str, message: &str) -> Bytes {
    let body = status_body(code, reason, message);
    if proto_stream {
        if let Ok(v) = serde_json::from_slice::<Value>(&body) {
            if let Ok(raw) = crate::proto::encode("v1", "Status", &v) {
                let env = crate::proto::envelope("v1", "Status", &raw);
                return Bytes::from(crate::proto::watch_frame("ERROR", &env));
            }
        }
    }
    let mut b = BytesMut::new();
    b.put_slice(b"{\"type\":\"ERROR\",\"object\":");
    b.put_slice(&body);
    b.put_slice(b"}\n");
    b.freeze()
}

#[allow(clippy::too_many_arguments)]
fn watch(
    store: Arc<Store>,
    k: usize,
    ns: Option<String>,
    filter: Filter,
    q: &ListQuery,
    principal: Option<Arc<str>>,
    node: bool,
    proto_stream: bool,
) -> Response<Body> {
    store.stats.watches.fetch_add(1, Relaxed);
    let from_rv: u64 = match q.resource_version.as_deref() {
        None | Some("") => 0,
        Some(s) => match s.parse() {
            Ok(v) => v,
            Err(_) => {
                return error(ApiError::bad_request(format!(
                    "invalid resourceVersion {s:?}"
                )))
            }
        },
    };
    // A streaming list: the watch begins with what exists, as ADDED
    // events, and a bookmark says where that ends. It is the watch from
    // version 0 this door has always served (everything that exists,
    // synthesized as ADDED), plus that bookmark; the version asked for
    // (`NotOlderThan`) is met by the read barrier before this is called.
    let initial = is_true(&q.send_initial_events);
    let bookmarks = is_true(&q.allow_watch_bookmarks);
    let from_rv = if initial { 0 } else { from_rv };
    // The store's version before the watch is opened: everything up to
    // it is in the replay, whatever kind of watch this turns out to be.
    let opened_at = if k == LEASE {
        store.lease_rv()
    } else {
        store.current_rv()
    };
    let (replay, mut rx) = match store.watch_as(k, ns.as_deref(), &filter, from_rv, principal, node)
    {
        Ok(x) => x,
        Err(e) => return error(e),
    };
    let timeout = Duration::from_secs(q.timeout_seconds.unwrap_or(1800).max(1));
    let (tx, body_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::convert::Infallible>>(1024);
    let ordered = rx.ordered();
    tokio::spawn(async move {
        let mut last_rv = from_rv;
        for ev in replay {
            if tx
                .send(Ok(encode_frame(proto_stream, k, ev.ty, &ev.obj)))
                .await
                .is_err()
            {
                return;
            }
            last_rv = last_rv.max(ev.rv);
            store.stats.watch_events.fetch_add(1, Relaxed);
        }
        // Everything the watch selects up to the version returned has
        // been sent (a ring cursor is drained to the published index; a
        // routed queue has no position, and yields none), then the
        // bookmark for it. `false`: the client is gone, or fell behind.
        let mut drained: Vec<Arc<Event>> = Vec::new();
        macro_rules! bookmark {
            ($floor:expr, $end:expr) => {{
                drained.clear();
                match rx.drain_to_published(&mut drained) {
                    Err(_) => {
                        let _ = tx
                            .send(Ok(error_frame(
                                proto_stream,
                                410,
                                "Expired",
                                "watch fell behind; relist",
                            )))
                            .await;
                        false
                    }
                    Ok(at) => {
                        let mut ok = true;
                        for ev in drained.drain(..) {
                            if ordered && ev.rv <= last_rv {
                                continue;
                            }
                            last_rv = last_rv.max(ev.rv);
                            ok &= tx
                                .send(Ok(encode_frame(proto_stream, k, ev.ty, &ev.obj)))
                                .await
                                .is_ok();
                        }
                        match at.or($floor) {
                            Some(rv) => {
                                ok && tx
                                    .send(Ok(bookmark_frame(
                                        proto_stream,
                                        k,
                                        rv.max(last_rv),
                                        $end,
                                    )))
                                    .await
                                    .is_ok()
                            }
                            None => ok,
                        }
                    }
                }
            }};
        }
        if initial && !bookmark!(Some(opened_at), true) {
            return;
        }
        let deadline = tokio::time::sleep(timeout);
        tokio::pin!(deadline);
        let mut every = tokio::time::interval(BOOKMARK_EVERY);
        every.tick().await;
        loop {
            tokio::select! {
                _ = &mut deadline => {
                    if bookmarks {
                        let _ = bookmark!(None::<u64>, false);
                    }
                    break;
                }
                _ = every.tick(), if bookmarks => {
                    if !bookmark!(None::<u64>, false) {
                        break;
                    }
                }
                r = rx.recv() => match r {
                    Ok(ev) => {
                        if ordered && ev.rv <= last_rv {
                            continue;
                        }
                        if ns.as_deref().is_some_and(|n| ev.obj.meta.namespace != n) || !filter.matches_obj(&ev.obj) {
                            continue;
                        }
                        // Which Leases an identified watcher sees is decided
                        // at publish time (store::lease_publish), not here.
                        if tx.send(Ok(encode_frame(proto_stream, k, ev.ty, &ev.obj))).await.is_err() {
                            break;
                        }
                        last_rv = last_rv.max(ev.rv);
                        store.stats.watch_events.fetch_add(1, Relaxed);
                    }
                    Err(WatchErr::Lagged) => {
                        let _ = tx.send(Ok(error_frame(proto_stream, 410, "Expired", "watch fell behind; relist"))).await;
                        break;
                    }
                    Err(WatchErr::Closed) => break,
                },
            }
        }
    });
    if proto_stream {
        PROTOBUF_RESPONSES.fetch_add(1, Relaxed);
    }
    Response::builder()
        .status(StatusCode::OK)
        .header(
            header::CONTENT_TYPE,
            if proto_stream {
                crate::proto::STREAM_CONTENT_TYPE
            } else {
                "application/json"
            },
        )
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from_stream(
            tokio_stream::wrappers::ReceiverStream::new(body_rx),
        ))
        .unwrap()
}

#[allow(clippy::too_many_arguments)] // axum extractors, one per request part
async fn item(
    State(store): State<Arc<Store>>,
    Extension(KindIdx(k)): Extension<KindIdx>,
    cert: Option<Extension<CertPrincipal>>,
    forwarded: Option<Extension<crate::forward::Forwarded>>,
    Path(params): Path<HashMap<String, String>>,
    uri: axum::http::Uri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    item_or_status(
        store,
        k,
        params,
        uri.query().unwrap_or("").to_string(),
        method,
        headers,
        body,
        false,
        cert,
        uri.clone(),
        forwarded.is_some(),
    )
    .await
}

#[allow(clippy::too_many_arguments)] // axum extractors, one per request part
async fn status(
    State(store): State<Arc<Store>>,
    Extension(KindIdx(k)): Extension<KindIdx>,
    cert: Option<Extension<CertPrincipal>>,
    forwarded: Option<Extension<crate::forward::Forwarded>>,
    Path(params): Path<HashMap<String, String>>,
    uri: axum::http::Uri,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
) -> Response<Body> {
    item_or_status(
        store,
        k,
        params,
        uri.query().unwrap_or("").to_string(),
        method,
        headers,
        body,
        true,
        cert,
        uri.clone(),
        forwarded.is_some(),
    )
    .await
}

/// `gracePeriodSeconds` from the query or the DeleteOptions body, which
/// kubelet sends in protobuf.
fn grace_period(query: &str, headers: &HeaderMap, body: &Bytes) -> Option<i64> {
    for kv in query.split('&') {
        if let Some(v) = kv.strip_prefix("gracePeriodSeconds=") {
            return v.parse().ok();
        }
    }
    if body.is_empty() {
        return None;
    }
    parse_body(headers, body)
        .ok()
        .and_then(|v| v["gracePeriodSeconds"].as_i64())
}

#[allow(clippy::too_many_arguments)] // axum extractors, one per request part
async fn item_or_status(
    store: Arc<Store>,
    k: usize,
    params: HashMap<String, String>,
    params_query: String,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
    status_only: bool,
    cert: Option<Extension<CertPrincipal>>,
    uri: axum::http::Uri,
    forwarded: bool,
) -> Response<Body> {
    store.stats.requests.fetch_add(1, Relaxed);
    if k == LEASE {
        let c = cert.as_deref();
        if let Some(r) =
            crate::forward::lease_http(&store, forwarded, &method, &uri, &headers, &body, c).await
        {
            return r;
        }
    }
    static ONCE: std::sync::Once = std::sync::Once::new();
    if std::env::var_os("KARAVEL_GATEWAY_DEBUG_HEADERS").is_some() {
        ONCE.call_once(|| eprintln!("gateway: first item request {method} headers: {headers:?}"));
    }
    let ns = params.get("ns").map(String::as_str).unwrap_or("");
    let name = params.get("name").map(String::as_str).unwrap_or("");
    let kind = &KINDS[k];
    {
        use crate::nodeauth::Verb;
        let verb = match method {
            Method::GET => Verb::Get,
            Method::PUT => Verb::Update,
            Method::PATCH => Verb::Patch,
            Method::DELETE => Verb::Delete,
            _ => Verb::Get,
        };
        if let Some(r) = node_forbids(
            &store,
            cert.as_deref(),
            &crate::nodeauth::Req {
                kind: k,
                verb,
                status: status_only,
                ns,
                name,
                filter: None,
                body: None,
            },
        ) {
            return r;
        }
    }
    match method {
        Method::GET => {
            let asked = params_query
                .split('&')
                .find_map(|kv| kv.strip_prefix("resourceVersion="));
            let barrier = match asked {
                None | Some("") => store.read_barrier().await,
                Some(v) => match v.parse::<u64>() {
                    Ok(v) if v > 0 => store.read_barrier_at(v).await,
                    _ => Ok(()),
                },
            };
            if let Err(e) = barrier {
                return error(e);
            }
            match store.get(k, ns, name) {
                Some(o) => respond(&headers, StatusCode::OK, k, &o),
                None => error(ApiError::not_found(&format!(
                    "{} \"{}\"",
                    kind.plural, name
                ))),
            }
        }
        Method::PUT => {
            if !json_content(&headers) {
                return unsupported_media(&headers);
            }
            if k == LEASE && !status_only && !is_protobuf(&headers) {
                if let Some(r) =
                    store.renew_lease_as(ns, name, &body, principal(&headers, cert.as_deref()))
                {
                    return match r {
                        Ok(o) => {
                            note_write(&store, k);
                            respond(&headers, StatusCode::OK, k, &o)
                        }
                        Err(e) => error(e),
                    };
                }
            }
            let v = match parse_body(&headers, &body) {
                Ok(v) => v,
                Err(e) => return error(e),
            };
            match store
                .update_as(
                    k,
                    ns,
                    name,
                    v,
                    status_only,
                    principal(&headers, cert.as_deref()),
                )
                .await
            {
                Ok(o) => {
                    note_write(&store, k);
                    respond(&headers, StatusCode::OK, k, &o)
                }
                Err(e) => error(e),
            }
        }
        Method::PATCH => {
            let ct = headers
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("application/merge-patch+json")
                .to_string();
            if !(ct.contains("+json") || ct.starts_with("application/json")) {
                return unsupported_media(&headers);
            }
            match store.patch(k, ns, name, &ct, &body, status_only).await {
                Ok(o) => {
                    if status_only {
                        match k {
                            NODE => store.stats.node_status_patches.fetch_add(1, Relaxed),
                            POD => store.stats.pod_status_patches.fetch_add(1, Relaxed),
                            _ => 0,
                        };
                    }
                    respond(&headers, StatusCode::OK, k, &o)
                }
                Err(e) => error(e),
            }
        }
        Method::DELETE if !status_only => {
            match store
                .delete(k, ns, name, grace_period(&params_query, &headers, &body))
                .await
            {
                Ok(o) => respond(&headers, StatusCode::OK, k, &o),
                Err(e) => error(e),
            }
        }
        _ => error(ApiError {
            code: 405,
            reason: "MethodNotAllowed",
            message: format!("{method} not allowed"),
        }),
    }
}

#[allow(dead_code)]
fn _assert_event_send(_: Arc<Event>) {}

#[cfg(test)]
mod tests {
    use super::*;

    /// "Not now" says when: client-go waits and retries a 503 only if it
    /// carries `Retry-After`. Other errors do not.
    /// The Binding subresource, for a scheduler that is not the
    /// gateway's: the pod gets its node and `PodScheduled=True`, once.
    #[test]
    fn binding_assigns_a_pod_once() {
        use tower::ServiceExt;
        let store = Arc::new(Store::new());
        store
            .create(
                POD,
                "default",
                serde_json::json!({
                    "metadata": {"name": "p"},
                    "spec": {"schedulerName": "mine", "containers": [{"name": "c", "image": "x"}]},
                }),
            )
            .unwrap();
        let app = router(store.clone(), None);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let post = |pod: &str, node: &str| {
            let req = axum::http::Request::builder()
                .method("POST")
                .uri(format!("/api/v1/namespaces/default/pods/{pod}/binding"))
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::json!({"apiVersion": "v1", "kind": "Binding", "metadata": {"name": pod},
                        "target": {"apiVersion": "v1", "kind": "Node", "name": node}})
                    .to_string(),
                ))
                .unwrap();
            rt.block_on(app.clone().oneshot(req))
                .unwrap()
                .status()
                .as_u16()
        };
        assert_eq!(post("p", "n7"), 201);
        let p = store.get(POD, "default", "p").unwrap();
        assert_eq!(p.meta.node_name, "n7");
        let v: serde_json::Value = serde_json::from_slice(&p.json()).unwrap();
        assert!(v["status"]["conditions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["type"] == "PodScheduled" && c["status"] == "True"));
        assert_eq!(post("p", "n8"), 409, "already assigned");
        assert_eq!(store.get(POD, "default", "p").unwrap().meta.node_name, "n7");
        assert_eq!(post("nobody", "n7"), 404);
    }

    /// The frames of a watch that ends by its timeout, as JSON values.
    fn watch_frames(
        store: &Arc<Store>,
        query: &str,
        user: Option<&str>,
    ) -> (u16, Vec<serde_json::Value>) {
        use tower::ServiceExt;
        let app = router(store.clone(), None);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let mut req = axum::http::Request::builder().method("GET").uri(format!(
            "/api/v1/namespaces/default/configmaps?watch=1&timeoutSeconds=1&{query}"
        ));
        if let Some(u) = user {
            req = req.header("impersonate-user", u);
        }
        let req = req.body(Body::empty()).unwrap();
        rt.block_on(async {
            let resp = app.oneshot(req).await.unwrap();
            let code = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            let frames = body
                .split(|b| *b == b'\n')
                .filter(|l| !l.is_empty())
                .map(|l| serde_json::from_slice(l).unwrap())
                .collect();
            (code, frames)
        })
    }

    fn cm(store: &Store, name: &str) -> u64 {
        store
            .create(
                crate::store::CONFIGMAP,
                "default",
                serde_json::json!({"metadata": {"name": name}, "data": {}}),
            )
            .unwrap()
            .rv
    }

    /// `allowWatchBookmarks`: a watch that asked is told how far it has
    /// been served even when nothing it selects has changed, so it can
    /// resume from there and not from its last event. One that did not
    /// ask gets none.
    #[test]
    fn a_watch_gets_bookmarks_when_it_asks() {
        let store = Arc::new(Store::new());
        let first = cm(&store, "a");
        cm(&store, "b");
        // Something the watch does not select moves the store on.
        let last = store
            .create(
                crate::store::CONFIGMAP,
                "kube-system",
                serde_json::json!({"metadata": {"name": "elsewhere"}}),
            )
            .unwrap()
            .rv;
        let (code, frames) = watch_frames(
            &store,
            &format!("resourceVersion={first}&allowWatchBookmarks=true"),
            None,
        );
        assert_eq!(code, 200);
        let types: Vec<&str> = frames.iter().map(|f| f["type"].as_str().unwrap()).collect();
        assert_eq!(types, ["ADDED", "BOOKMARK"], "{frames:?}");
        let mark = &frames[1]["object"];
        assert_eq!(mark["kind"], "ConfigMap");
        assert_eq!(mark["metadata"]["resourceVersion"], last.to_string());
        let (_, frames) = watch_frames(&store, &format!("resourceVersion={first}"), None);
        assert!(frames.iter().all(|f| f["type"] != "BOOKMARK"), "{frames:?}");
    }

    /// `sendInitialEvents` (a streaming list): what exists arrives as
    /// ADDED events, then a bookmark annotated as their end at the
    /// version they are as of, then the watch goes on.
    #[test]
    fn a_watch_can_begin_with_what_exists() {
        let store = Arc::new(Store::new());
        cm(&store, "a");
        let last = cm(&store, "b");
        let q = "sendInitialEvents=true&resourceVersionMatch=NotOlderThan&allowWatchBookmarks=true";
        let (code, frames) = watch_frames(&store, q, None);
        assert_eq!(code, 200, "{frames:?}");
        let types: Vec<&str> = frames.iter().map(|f| f["type"].as_str().unwrap()).collect();
        assert_eq!(&types[..3], ["ADDED", "ADDED", "BOOKMARK"], "{frames:?}");
        let end = &frames[2]["object"]["metadata"];
        assert_eq!(end["annotations"]["k8s.io/initial-events-end"], "true");
        assert_eq!(end["resourceVersion"], last.to_string());
        // The same for a node's identity, whose watches are routed.
        let (code, frames) = watch_frames(&store, q, Some("kwok-0"));
        assert_eq!(code, 200);
        let ends = frames
            .iter()
            .filter(|f| {
                f["object"]["metadata"]["annotations"]["k8s.io/initial-events-end"] == "true"
            })
            .count();
        assert_eq!(ends, 1, "{frames:?}");
        assert_eq!(frames.iter().filter(|f| f["type"] == "ADDED").count(), 2);
    }

    fn get(store: &Arc<Store>, uri: &str) -> (u16, serde_json::Value) {
        use tower::ServiceExt;
        let app = router(store.clone(), None);
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let req = axum::http::Request::builder()
            .method("GET")
            .uri(uri)
            .body(Body::empty())
            .unwrap();
        rt.block_on(async {
            let resp = app.oneshot(req).await.unwrap();
            let code = resp.status().as_u16();
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            (code, serde_json::from_slice(&body).unwrap_or_default())
        })
    }

    /// Everything a client writes is an object.
    #[test]
    fn a_body_that_is_not_an_object_is_refused() {
        let json = HeaderMap::new();
        for body in ["[]", "5", "\"a\"", "null"] {
            let r = parse_body(&json, &Bytes::from(body));
            assert_eq!(r.expect_err(body).code, 400);
        }
        assert!(parse_body(&json, &Bytes::from("{}")).is_ok());
    }

    /// A list at exactly a version is that version's state or nothing:
    /// the store keeps one state, so only its own version can be had,
    /// and any other is gone (410), which a client answers by listing
    /// again. It is not answered with the current state under another
    /// version's name.
    #[test]
    fn a_list_at_an_exact_version() {
        let store = Arc::new(Store::new());
        let first = cm(&store, "a");
        let last = cm(&store, "b");
        let at = |rv: u64| {
            format!("/api/v1/namespaces/default/configmaps?resourceVersionMatch=Exact&resourceVersion={rv}")
        };
        let (code, list) = get(&store, &at(last));
        assert_eq!(code, 200);
        assert_eq!(list["metadata"]["resourceVersion"], last.to_string());
        assert_eq!(list["items"].as_array().unwrap().len(), 2);
        let (code, status) = get(&store, &at(first));
        assert_eq!(
            (code, status["reason"].as_str()),
            (410, Some("Expired")),
            "{status}"
        );
        let (code, _) = get(&store, &at(last + 1000));
        assert_eq!(code, 504);
        let (code, _) = get(
            &store,
            "/api/v1/namespaces/default/configmaps?resourceVersionMatch=Exact",
        );
        assert_eq!(code, 400);
        let (code, _) = get(
            &store,
            "/api/v1/namespaces/default/configmaps?resourceVersionMatch=Sometime&resourceVersion=5",
        );
        assert_eq!(code, 400);
        // Not older than a version the store has reached: what it has.
        let (code, list) = get(&store, &format!("/api/v1/namespaces/default/configmaps?resourceVersionMatch=NotOlderThan&resourceVersion={first}"));
        assert_eq!((code, list["items"].as_array().unwrap().len()), (200, 2));
    }

    /// The field selectors upstream has for each kind, beyond the ones
    /// the indexes serve; and a field it does not have is refused, not
    /// ignored.
    #[test]
    fn field_selectors_by_kind() {
        let store = Arc::new(Store::new());
        let pod = |name: &str, sched: &str, phase: &str| {
            store
                .create(POD, "default", serde_json::json!({
                    "metadata": {"name": name},
                    "spec": {"schedulerName": sched, "restartPolicy": "Always", "nodeName": "n1",
                             "containers": [{"name": "c", "image": "x"}]},
                    "status": {"phase": phase},
                }))
                .unwrap();
        };
        pod("a", "default-scheduler", "Running");
        pod("b", "mine", "Pending");
        pod("c", "mine", "Running");
        let names = |sel: &str| -> Vec<String> {
            let (code, list) = get(
                &store,
                &format!("/api/v1/namespaces/default/pods?fieldSelector={sel}"),
            );
            assert_eq!(code, 200, "{sel}: {list}");
            let mut v: Vec<String> = list["items"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p["metadata"]["name"].as_str().unwrap().to_string())
                .collect();
            v.sort();
            v
        };
        assert_eq!(names("status.phase=Running"), ["a", "c"]);
        assert_eq!(names("status.phase!=Running"), ["b"]);
        assert_eq!(names("spec.schedulerName=mine,status.phase=Running"), ["c"]);
        assert_eq!(
            names("spec.nodeName=n1,spec.schedulerName=mine"),
            ["b", "c"]
        );
        assert_eq!(names("spec.restartPolicy=Never"), Vec::<String>::new());
        // An Event by what it is about.
        for (n, about, reason) in [
            ("e1", "a", "Scheduled"),
            ("e2", "b", "FailedScheduling"),
            ("e3", "a", "Pulled"),
        ] {
            store
                .create(
                    crate::store::EVENT,
                    "default",
                    serde_json::json!({
                        "metadata": {"name": n},
                        "involvedObject": {"kind": "Pod", "name": about, "namespace": "default"},
                        "reason": reason, "type": "Normal",
                    }),
                )
                .unwrap();
        }
        let (code, list) = get(&store, "/api/v1/namespaces/default/events?fieldSelector=involvedObject.name=a,reason=Scheduled");
        assert_eq!(code, 200);
        let got: Vec<&str> = list["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e["metadata"]["name"].as_str().unwrap())
            .collect();
        assert_eq!(got, ["e1"]);
        // Not a field of the kind.
        let (code, status) = get(
            &store,
            "/api/v1/namespaces/default/pods?fieldSelector=spec.priority=5",
        );
        assert_eq!(code, 400, "{status}");
        let (code, _) = get(
            &store,
            "/api/v1/namespaces/default/configmaps?fieldSelector=status.phase=Running",
        );
        assert_eq!(code, 400);
    }

    #[test]
    fn unavailable_says_when_to_come_back() {
        let r = error(ApiError::unavailable("no leader".into()));
        assert_eq!(r.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(r.headers().get(header::RETRY_AFTER).unwrap(), "1");
        let r = error(ApiError::conflict("x".into()));
        assert!(r.headers().get(header::RETRY_AFTER).is_none());
    }
}
