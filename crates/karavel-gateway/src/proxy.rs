//! The gateway as an authenticating front proxy for the north door.
//!
//! The gateway serves the kubelet whitelist from the store; everything
//! else a node (or anyone pointed at the gateway) asks for is forwarded to
//! the stock kube-apiserver, which is the authority for the rest of the
//! API. The forwarding uses the mechanism the apiserver already trusts
//! from kube-aggregator: the gateway presents a front-proxy client
//! certificate (`--requestheader-client-ca-file`,
//! `--requestheader-allowed-names`) and carries the caller's verified
//! identity in `X-Remote-User` / `X-Remote-Group`, so the apiserver
//! authenticates the request as the kubelet itself and its Node and RBAC
//! authorizers apply unchanged. A caller without a certificate keeps its
//! `Authorization` header and is authenticated by the apiserver (service
//! account tokens, bootstrap tokens).
//!
//! Watches and other streaming responses are forwarded as they arrive.
//! Connection upgrades (exec, attach, port-forward through the gateway)
//! are not forwarded; those are not node paths.

use crate::api::CertPrincipal;
use axum::body::Body;
use axum::http::uri::{Authority, Scheme};
use axum::http::{header, HeaderName, HeaderValue, Request, Response, StatusCode, Uri};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use rustls::pki_types::ServerName;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

/// Requests forwarded to the apiserver, for the harness.
pub static PROXIED: AtomicU64 = AtomicU64::new(0);
/// Forwarded requests the apiserver could not be reached for.
pub static PROXY_ERRORS: AtomicU64 = AtomicU64::new(0);

pub struct ProxyConfig {
    /// `https://host:port` of the apiserver.
    pub url: String,
    /// CA the apiserver's serving certificate chains to.
    pub ca_pem: Vec<u8>,
    /// The gateway's front-proxy client certificate and key.
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

type HttpsClient = Client<Https, Body>;

pub struct Proxy {
    client: HttpsClient,
    scheme: Scheme,
    authority: Authority,
}

const HOP_BY_HOP: [HeaderName; 8] = [
    header::CONNECTION,
    HeaderName::from_static("keep-alive"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

impl Proxy {
    pub fn new(cfg: &ProxyConfig) -> Proxy {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let uri: Uri = cfg.url.parse().expect("apiserver url");
        let scheme = uri.scheme().cloned().unwrap_or(Scheme::HTTPS);
        let authority = uri.authority().cloned().expect("apiserver url authority");
        let mut roots = rustls::RootCertStore::empty();
        for c in rustls_pemfile::certs(&mut &cfg.ca_pem[..]) {
            roots
                .add(c.expect("apiserver ca pem"))
                .expect("apiserver ca");
        }
        let certs = rustls_pemfile::certs(&mut &cfg.cert_pem[..])
            .collect::<Result<Vec<_>, _>>()
            .expect("front-proxy cert pem");
        let key = rustls_pemfile::private_key(&mut &cfg.key_pem[..])
            .expect("front-proxy key pem")
            .expect("a private key in pem");
        let mut tls = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(certs, key)
            .expect("front-proxy client cert");
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let mut http = HttpConnector::new();
        http.enforce_http(false);
        http.set_nodelay(true);
        let https = Https {
            http,
            tls: tokio_rustls::TlsConnector::from(Arc::new(tls)),
        };
        let client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(std::time::Duration::from_secs(90))
            .build(https);
        Proxy {
            client,
            scheme,
            authority,
        }
    }

    /// Forward `req` as `who` (a verified certificate identity), or as
    /// whatever credential the request carries when there is none.
    pub async fn forward(
        &self,
        mut req: Request<Body>,
        who: Option<&CertPrincipal>,
    ) -> Response<Body> {
        PROXIED.fetch_add(1, Relaxed);
        let mut parts = req.uri().clone().into_parts();
        parts.scheme = Some(self.scheme.clone());
        parts.authority = Some(self.authority.clone());
        if parts.path_and_query.is_none() {
            parts.path_and_query = Some("/".parse().unwrap());
        }
        *req.uri_mut() = Uri::from_parts(parts).expect("proxied uri");
        let h = req.headers_mut();
        for name in HOP_BY_HOP.iter() {
            h.remove(name);
        }
        h.remove(header::HOST);
        // Only the gateway may assert an identity.
        let asserted: Vec<HeaderName> = h
            .keys()
            .filter(|k| k.as_str().starts_with("x-remote-"))
            .cloned()
            .collect();
        for k in asserted {
            h.remove(k);
        }
        if let Some(p) = who {
            h.remove(header::AUTHORIZATION);
            if let Ok(v) = HeaderValue::from_str(&p.name) {
                h.insert("x-remote-user", v);
            }
            for g in p.groups.iter() {
                if let Ok(v) = HeaderValue::from_str(g) {
                    h.append("x-remote-group", v);
                }
            }
        }
        match self.client.request(req).await {
            Ok(resp) => {
                let (mut parts, body) = resp.into_parts();
                for name in HOP_BY_HOP.iter() {
                    parts.headers.remove(name);
                }
                Response::from_parts(parts, Body::new(body))
            }
            Err(e) => {
                PROXY_ERRORS.fetch_add(1, Relaxed);
                let msg = format!("the north door is unavailable: {e}");
                let body = serde_json::json!({
                    "kind": "Status", "apiVersion": "v1", "metadata": {},
                    "status": "Failure", "message": msg, "reason": "ServiceUnavailable", "code": 503,
                });
                Response::builder()
                    .status(StatusCode::SERVICE_UNAVAILABLE)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&body).unwrap()))
                    .unwrap()
            }
        }
    }
}

/// TCP + rustls connector for the legacy hyper client (hyper-rustls
/// without the crate: the gateway already carries rustls).
#[derive(Clone)]
struct Https {
    http: HttpConnector,
    tls: tokio_rustls::TlsConnector,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl tower::Service<Uri> for Https {
    type Response = TlsStream;
    type Error = BoxError;
    type Future =
        std::pin::Pin<Box<dyn std::future::Future<Output = Result<TlsStream, BoxError>> + Send>>;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), BoxError>> {
        self.http.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        let mut http = self.http.clone();
        let tls = self.tls.clone();
        Box::pin(async move {
            let host = dst.host().unwrap_or("localhost").to_string();
            let tcp = http.call(dst).await.map_err(|e| Box::new(e) as BoxError)?;
            let name = ServerName::try_from(host.clone())
                .or_else(|_| ServerName::try_from("localhost".to_string()))
                .map_err(|e| Box::new(e) as BoxError)?;
            let s = tls.connect(name, tcp.into_inner()).await?;
            Ok(TlsStream(hyper_util::rt::TokioIo::new(s)))
        })
    }
}

type Inner = hyper_util::rt::TokioIo<tokio_rustls::client::TlsStream<tokio::net::TcpStream>>;

/// The TLS connection as hyper sees it: `Connection` tells the client
/// whether ALPN picked HTTP/2.
struct TlsStream(Inner);

impl hyper_util::client::legacy::connect::Connection for TlsStream {
    fn connected(&self) -> hyper_util::client::legacy::connect::Connected {
        let (_, session) = self.0.inner().get_ref();
        let c = hyper_util::client::legacy::connect::Connected::new();
        if session.alpn_protocol() == Some(b"h2") {
            c.negotiated_h2()
        } else {
            c
        }
    }
}

impl hyper::rt::Read for TlsStream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: hyper::rt::ReadBufCursor<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

impl hyper::rt::Write for TlsStream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }
    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }
    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}
