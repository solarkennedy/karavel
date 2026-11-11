//! TLS between replicas (ARCHITECTURE.md §10).
//!
//! The replication transport carries the log, the snapshots, forwarded
//! writes and, through the application's calls, a caller's identity as
//! another replica verified it. With TLS on, both ends of every
//! connection present a certificate signed by the cluster's CA: a peer
//! without one is not spoken to, in either direction. A replica's
//! certificate also names it: the caller asks for `replica-<id>.karavel`
//! and the callee's certificate must carry that name, so a holder of one
//! replica's key cannot answer as another.
//!
//! All or nothing: a cluster's replicas are all started with TLS or all
//! without. A replica that is not does not understand one that is.

use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

/// PEM: the cluster CA every replica's certificate is signed by, and
/// this replica's certificate and key. The certificate carries the DNS
/// name [`server_name`] of this replica's id and may be used as both a
/// server's and a client's.
#[derive(Clone)]
pub struct TlsOpts {
    pub ca_pem: Vec<u8>,
    pub cert_pem: Vec<u8>,
    pub key_pem: Vec<u8>,
}

impl std::fmt::Debug for TlsOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TlsOpts")
    }
}

/// The name replica `id`'s certificate carries.
pub fn server_name(id: u64) -> String {
    format!("replica-{id}.karavel")
}

#[derive(Clone)]
pub(crate) struct Tls {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
}

fn bad(what: &str, e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, format!("raft TLS {what}: {e}"))
}

pub(crate) fn build(o: &TlsOpts) -> io::Result<Tls> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let certs = |pem: &[u8], what: &str| -> io::Result<Vec<CertificateDer<'static>>> {
        let v = rustls_pemfile::certs(&mut &pem[..])
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| bad(what, e))?;
        if v.is_empty() {
            return Err(bad(what, "no certificate in the PEM"));
        }
        Ok(v)
    };
    let key = || -> io::Result<PrivateKeyDer<'static>> {
        rustls_pemfile::private_key(&mut &o.key_pem[..])
            .map_err(|e| bad("key", e))?
            .ok_or_else(|| bad("key", "no private key in the PEM"))
    };
    let mut roots = rustls::RootCertStore::empty();
    for c in certs(&o.ca_pem, "CA")? {
        roots.add(c).map_err(|e| bad("CA", e))?;
    }
    let roots = Arc::new(roots);
    // A caller without a certificate from the CA is refused: there is no
    // `allow_unauthenticated` here, unlike the south door, where a
    // client may carry a token instead.
    let verifier = rustls::server::WebPkiClientVerifier::builder(roots.clone())
        .build()
        .map_err(|e| bad("CA", e))?;
    let server = rustls::ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs(&o.cert_pem, "certificate")?, key()?)
        .map_err(|e| bad("certificate", e))?;
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_client_auth_cert(certs(&o.cert_pem, "certificate")?, key()?)
        .map_err(|e| bad("certificate", e))?;
    Ok(Tls {
        acceptor: TlsAcceptor::from(Arc::new(server)),
        connector: TlsConnector::from(Arc::new(client)),
    })
}

/// A connection to a peer, with or without TLS under it.
pub enum Conn {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::TlsStream<TcpStream>>),
}

impl Conn {
    /// The caller's side: TLS as replica `target` if `tls`, checking the
    /// certificate it presents carries that replica's name.
    pub(crate) async fn client(
        tcp: TcpStream,
        tls: Option<&TlsConnector>,
        target: u64,
    ) -> io::Result<Conn> {
        let Some(tls) = tls else {
            return Ok(Conn::Plain(tcp));
        };
        let name = ServerName::try_from(server_name(target)).map_err(|e| bad("name", e))?;
        let s = tls.connect(name, tcp).await?;
        Ok(Conn::Tls(Box::new(tokio_rustls::TlsStream::Client(s))))
    }

    /// The callee's side: TLS if `tls`, requiring the caller's
    /// certificate.
    pub(crate) async fn server(tcp: TcpStream, tls: Option<&TlsAcceptor>) -> io::Result<Conn> {
        let Some(tls) = tls else {
            return Ok(Conn::Plain(tcp));
        };
        let s = tls.accept(tcp).await?;
        Ok(Conn::Tls(Box::new(tokio_rustls::TlsStream::Server(s))))
    }
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_flush(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Conn::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Conn::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}
