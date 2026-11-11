//! TLS for the south door: standard Kubernetes node mTLS. The gateway
//! terminates TLS with rustls, optionally verifies client certificates
//! against a CA, and makes the certificate's common name (`system:node:X`
//! for kubelet) the request's principal. Also a dev CA for harnesses, so a
//! test can mint a server cert and one client cert per node agent.

use crate::api::{router, CertPrincipal};
use crate::store::Store;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio_rustls::TlsAcceptor;
use tower::ServiceExt;

pub struct TlsConfig {
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
    /// CA to verify client certificates against. Clients without a
    /// certificate are still accepted (they may carry a bearer token).
    pub client_ca_pem: Option<Vec<u8>>,
}

fn certs_from_pem(pem: &[u8]) -> Vec<CertificateDer<'static>> {
    rustls_pemfile::certs(&mut &pem[..])
        .collect::<Result<Vec<_>, _>>()
        .expect("certificate pem")
}

fn key_from_pem(pem: &[u8]) -> PrivateKeyDer<'static> {
    rustls_pemfile::private_key(&mut &pem[..])
        .expect("key pem")
        .expect("a private key in pem")
}

pub fn server_config(tls: &TlsConfig) -> Arc<rustls::ServerConfig> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certs = certs_from_pem(&tls.cert_pem);
    let key = key_from_pem(&tls.key_pem);
    let builder = rustls::ServerConfig::builder();
    let mut cfg = match &tls.client_ca_pem {
        Some(ca) => {
            let mut roots = rustls::RootCertStore::empty();
            for c in certs_from_pem(ca) {
                roots.add(c).expect("ca cert");
            }
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .allow_unauthenticated()
                .build()
                .expect("client verifier");
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    }
    .with_single_cert(certs, key)
    .expect("server cert");
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Arc::new(cfg)
}

/// Whether the leaf certificate's subject has `system:nodes` among its
/// organizations (kubelet's identity; the harness mints kwok's the same).
pub fn is_node_cert(der: &[u8]) -> bool {
    let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) else {
        return false;
    };
    let node = cert
        .subject()
        .iter_organization()
        .any(|o| o.as_str().ok() == Some("system:nodes"));
    node
}

/// The leaf certificate's organizations, which Kubernetes reads as the
/// identity's groups.
pub fn organizations(der: &[u8]) -> Vec<String> {
    let Ok((_, cert)) = x509_parser::parse_x509_certificate(der) else {
        return Vec::new();
    };
    cert.subject()
        .iter_organization()
        .filter_map(|o| o.as_str().ok().map(str::to_string))
        .collect()
}

/// Common name of the leaf certificate, e.g. `system:node:kwok-node-0`.
pub fn common_name(der: &[u8]) -> Option<String> {
    let (_, cert) = x509_parser::parse_x509_certificate(der).ok()?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .and_then(|cn| cn.as_str().ok())
        .map(str::to_string);
    cn
}

pub async fn serve_tls(
    listener: tokio::net::TcpListener,
    store: Arc<Store>,
    tls: &TlsConfig,
    proxy: Option<Arc<crate::proxy::Proxy>>,
) {
    let acceptor = TlsAcceptor::from(server_config(tls));
    let app = router(store, proxy);
    loop {
        let Ok((tcp, _)) = listener.accept().await else {
            continue;
        };
        let _ = tcp.set_nodelay(true);
        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let stream = match acceptor.accept(tcp).await {
                Ok(s) => s,
                Err(_) => return,
            };
            let principal: Option<CertPrincipal> = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|cs| cs.first())
                .and_then(|c| {
                    common_name(c.as_ref()).map(|cn| CertPrincipal {
                        name: Arc::from(cn),
                        node: is_node_cert(c.as_ref()),
                        groups: Arc::from(organizations(c.as_ref())),
                    })
                });
            let svc = hyper::service::service_fn(
                move |mut req: hyper::Request<hyper::body::Incoming>| {
                    if let Some(p) = &principal {
                        req.extensions_mut().insert(p.clone());
                    }
                    let app = app.clone();
                    async move { app.oneshot(req).await }
                },
            );
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(stream), svc)
                .await;
        });
    }
}

/// Run the TLS gateway on its own tokio runtime in a new thread.
pub fn spawn_tls_server(
    addr: SocketAddr,
    store: Arc<Store>,
    workers: usize,
    tls: TlsConfig,
) -> crate::api::ServerHandle {
    spawn_tls_server_with(addr, store, workers, tls, None)
}

/// As `spawn_tls_server`, fronting a kube-apiserver: what the gateway
/// does not serve is forwarded through `proxy` as the caller.
pub fn spawn_tls_server_with(
    addr: SocketAddr,
    store: Arc<Store>,
    workers: usize,
    tls: TlsConfig,
    proxy: Option<Arc<crate::proxy::Proxy>>,
) -> crate::api::ServerHandle {
    // Bind here so a port in use fails the caller, not a thread.
    let std_listener =
        std::net::TcpListener::bind(addr).unwrap_or_else(|e| panic!("bind {addr}: {e}"));
    std_listener.set_nonblocking(true).expect("nonblocking");
    crate::api::ServerHandle::new("gateway-tls", workers, async move {
        let listener = tokio::net::TcpListener::from_std(std_listener).expect("listener");
        serve_tls(listener, store, &tls, proxy).await;
    })
}

/// A throwaway CA for harnesses: server certs for an address, client certs
/// with a given CN (`system:node:<name>` for kubelet-style identities).
pub struct DevCa {
    cert: rcgen::Certificate,
    key: rcgen::KeyPair,
}

impl Default for DevCa {
    fn default() -> Self {
        Self::new()
    }
}

impl DevCa {
    pub fn new() -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "karavel-dev-ca");
        let key = rcgen::KeyPair::generate().expect("ca key");
        let cert = params.self_signed(&key).expect("ca cert");
        DevCa { cert, key }
    }

    /// Reuse the CA in `dir` (`ca.pem`, `ca-key.pem`) if present, else
    /// create and save one, so agents keep working across gateway restarts.
    pub fn load_or_create(dir: &std::path::Path) -> Self {
        let cert_path = dir.join("ca.pem");
        let key_path = dir.join("ca-key.pem");
        if let (Ok(cert_pem), Ok(key_pem)) = (
            std::fs::read_to_string(&cert_path),
            std::fs::read_to_string(&key_path),
        ) {
            if let (Ok(key), Ok(params)) = (
                rcgen::KeyPair::from_pem(&key_pem),
                rcgen::CertificateParams::from_ca_cert_pem(&cert_pem),
            ) {
                if let Ok(cert) = params.self_signed(&key) {
                    return DevCa { cert, key };
                }
            }
        }
        let ca = Self::new();
        std::fs::create_dir_all(dir).expect("ca dir");
        std::fs::write(&cert_path, ca.ca_pem()).expect("write ca.pem");
        std::fs::write(&key_path, ca.key.serialize_pem()).expect("write ca-key.pem");
        ca
    }

    pub fn ca_pem(&self) -> Vec<u8> {
        self.cert.pem().into_bytes()
    }

    /// (cert pem, key pem) for a server reachable at `addr`.
    pub fn server(&self, addr: SocketAddr) -> (Vec<u8>, Vec<u8>) {
        let mut params =
            rcgen::CertificateParams::new(vec!["localhost".to_string()]).expect("params");
        params
            .subject_alt_names
            .push(rcgen::SanType::IpAddress(addr.ip()));
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "karavel-gateway");
        let key = rcgen::KeyPair::generate().expect("key");
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .expect("server cert");
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    }

    /// (cert pem, key pem) for replica `id` of a replicated store: the
    /// name its peers ask for (`karavel_repl::tls::server_name`), usable
    /// as a server's certificate and as a client's, since a replica is
    /// both to the others.
    pub fn replica(&self, id: u64) -> (Vec<u8>, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(vec![karavel_repl::tls::server_name(id)])
            .expect("params");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, format!("karavel-replica-{id}"));
        params.extended_key_usages = vec![
            rcgen::ExtendedKeyUsagePurpose::ServerAuth,
            rcgen::ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = rcgen::KeyPair::generate().expect("key");
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .expect("replica cert");
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    }

    /// (cert pem, key pem) for a client with common name `cn` and
    /// organization `org` (kubelet uses `system:nodes`).
    pub fn client(&self, cn: &str, org: &str) -> (Vec<u8>, Vec<u8>) {
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).expect("params");
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, cn);
        params
            .distinguished_name
            .push(rcgen::DnType::OrganizationName, org);
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let key = rcgen::KeyPair::generate().expect("key");
        let cert = params
            .signed_by(&key, &self.cert, &self.key)
            .expect("client cert");
        (cert.pem().into_bytes(), key.serialize_pem().into_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dev_ca_round_trip() {
        let ca = DevCa::new();
        let (cert, _key) = ca.client("system:node:n1", "system:nodes");
        let der = certs_from_pem(&cert);
        assert_eq!(
            common_name(der[0].as_ref()).as_deref(),
            Some("system:node:n1")
        );
        let dir = std::env::temp_dir().join(format!("karavel-devca-{}", std::process::id()));
        let a = DevCa::load_or_create(&dir);
        let b = DevCa::load_or_create(&dir);
        assert_eq!(a.key.serialize_pem(), b.key.serialize_pem());
        let _ = std::fs::remove_dir_all(&dir);
        let (scert, skey) = ca.server("127.0.0.1:1".parse().unwrap());
        let _ = server_config(&TlsConfig {
            cert_pem: scert,
            key_pem: skey,
            client_ca_pem: Some(ca.ca_pem()),
        });
    }
}
