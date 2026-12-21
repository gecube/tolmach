//! TLS for the gateway: the HTTPS/WSS listener, and WebSocket connections the gateway and its
//! CLI make (replica to replica, `watch`, `order`).
//!
//! * The server certificate is re-read when its files change, so cert-manager can rotate it
//!   without a restart.
//! * Replicas reach each other by pod IP but verify the certificate against a service name
//!   (`peer_name`), so one certificate for `tolmach.<namespace>.svc` covers every replica.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use axum::Router;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use serde::Deserialize;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tolmach_engine::transport::Stream;
use tower_service::Service;
use tracing::{debug, info, warn};

use crate::config::expand_home;

/// `[server.tls]`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsSettings {
    pub cert_file: String,
    pub key_file: String,
    /// CA replicas trust each other by (cert-manager: `ca.crt` of the same Secret).
    pub ca_file: Option<String>,
    /// Name in the certificate that replicas verify each other by (`tolmach.<ns>.svc`).
    pub peer_name: Option<String>,
}

fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::aws_lc_rs::default_provider())
}

fn load_key(cert: &Path, key: &Path) -> Result<CertifiedKey> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("reading {}", cert.display()))?
        .collect::<Result<_, _>>()
        .with_context(|| format!("parsing {}", cert.display()))?;
    if certs.is_empty() {
        bail!("no certificate in {}", cert.display());
    }
    let key = PrivateKeyDer::from_pem_file(key).with_context(|| format!("reading {}", key.display()))?;
    let signing = provider().key_provider.load_private_key(key).context("loading the private key")?;
    Ok(CertifiedKey::new(certs, signing))
}

fn mtime(p: &Path) -> Option<SystemTime> {
    std::fs::metadata(p).and_then(|m| m.modified()).ok()
}

/// Serves the current certificate; re-reads the files when they change.
#[derive(Debug)]
pub struct ReloadingCert {
    cert: PathBuf,
    key: PathBuf,
    current: RwLock<Arc<CertifiedKey>>,
    seen: Mutex<(Option<SystemTime>, Instant)>,
}

impl ReloadingCert {
    pub fn new(cert: PathBuf, key: PathBuf) -> Result<Self> {
        let k = load_key(&cert, &key)?;
        let m = mtime(&cert);
        Ok(Self { cert, key, current: RwLock::new(Arc::new(k)), seen: Mutex::new((m, Instant::now())) })
    }

    fn maybe_reload(&self) {
        let mut seen = self.seen.lock().unwrap();
        if seen.1.elapsed() < Duration::from_secs(10) {
            return;
        }
        seen.1 = Instant::now();
        let m = mtime(&self.cert);
        if m == seen.0 {
            return;
        }
        match load_key(&self.cert, &self.key) {
            Ok(k) => {
                *self.current.write().unwrap() = Arc::new(k);
                seen.0 = m;
                info!(cert = %self.cert.display(), "TLS certificate reloaded");
            }
            // A half-written rotation: keep serving the old one and try again later.
            Err(e) => warn!(error = %e, "TLS certificate changed but does not load yet"),
        }
    }
}

impl ResolvesServerCert for ReloadingCert {
    fn resolve(&self, _hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.maybe_reload();
        Some(self.current.read().unwrap().clone())
    }
}

pub fn server_config(t: &TlsSettings) -> Result<Arc<rustls::ServerConfig>> {
    let resolver = ReloadingCert::new(expand_home(&t.cert_file), expand_home(&t.key_file))?;
    let mut cfg = rustls::ServerConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_cert_resolver(Arc::new(resolver));
    // WebSocket upgrades are HTTP/1.1.
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(Arc::new(cfg))
}

/// Serves `app` over TLS until `shutdown` flips. Connections in flight finish on their own.
pub async fn serve_tls(
    listener: TcpListener,
    app: Router,
    cfg: Arc<rustls::ServerConfig>,
    mut shutdown: watch::Receiver<bool>,
) {
    let acceptor = TlsAcceptor::from(cfg);
    loop {
        let (tcp, peer) = tokio::select! {
            r = listener.accept() => match r {
                Ok(x) => x,
                Err(e) => { warn!(error = %e, "accept"); continue; }
            },
            _ = shutdown.changed() => return,
        };
        let _ = tcp.set_nodelay(true);
        let acceptor = acceptor.clone();
        let app = app.clone();
        tokio::spawn(async move {
            let tls = match tokio::time::timeout(Duration::from_secs(10), acceptor.accept(tcp)).await {
                Ok(Ok(s)) => s,
                Ok(Err(e)) => return debug!(%peer, error = %e, "TLS handshake"),
                Err(_) => return debug!(%peer, "TLS handshake timeout"),
            };
            let svc = hyper::service::service_fn(move |req: hyper::Request<Incoming>| app.clone().call(req));
            if let Err(e) = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection_with_upgrades(TokioIo::new(tls), svc)
                .await
            {
                debug!(%peer, error = %e, "connection");
            }
        });
    }
}

/// Client-side TLS: which CA to trust and, for replicas, which name to verify.
#[derive(Clone)]
pub struct ClientTls {
    config: Arc<rustls::ClientConfig>,
    /// Verify this name instead of the host dialled (replicas dial pod IPs).
    pub name: Option<String>,
}

impl ClientTls {
    /// Trusts `ca_file` if given, otherwise the public web roots.
    pub fn new(ca_file: Option<&str>, name: Option<String>) -> Result<Self> {
        let mut roots = rustls::RootCertStore::empty();
        match ca_file {
            Some(f) => {
                let path = expand_home(f);
                for c in CertificateDer::pem_file_iter(&path).with_context(|| format!("reading {}", path.display()))? {
                    roots.add(c.context("parsing a CA certificate")?)?;
                }
                if roots.is_empty() {
                    bail!("no certificate in {}", path.display());
                }
            }
            None => roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
        }
        let config = rustls::ClientConfig::builder_with_provider(provider())
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots)
            .with_no_client_auth();
        Ok(Self { config: Arc::new(config), name })
    }
}

pub type Ws = WebSocketStream<Box<dyn Stream>>;

/// Opens a WebSocket to `url` (`ws://` or `wss://`). With TLS, the certificate is verified
/// against `tls.name` when set (replicas), else against the URL's host. `token` goes in
/// `Authorization: Bearer`.
/// Dial a WebSocket: TCP, TLS and the upgrade together within [`CONNECT_TIMEOUT`], so a peer
/// that accepts the connection and then answers nothing cannot hold the caller forever.
pub async fn connect(url: &str, token: Option<&str>, tls: Option<&ClientTls>) -> Result<Ws> {
    connect_within(CONNECT_TIMEOUT, url, token, tls).await
}

async fn connect_within(limit: Duration, url: &str, token: Option<&str>, tls: Option<&ClientTls>) -> Result<Ws> {
    tokio::time::timeout(limit, dial(url, token, tls)).await.context("connect timeout")?
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

async fn dial(url: &str, token: Option<&str>, tls: Option<&ClientTls>) -> Result<Ws> {
    let mut req = url.into_client_request()?;
    if let Some(t) = token {
        req.headers_mut().insert("authorization", format!("Bearer {t}").parse()?);
    }
    let uri = req.uri().clone();
    let host = uri.host().context("URL without a host")?.trim_matches(['[', ']']).to_string();
    let secure = uri.scheme_str() == Some("wss");
    let port = uri.port_u16().unwrap_or(if secure { 443 } else { 80 });
    let tcp = TcpStream::connect((host.as_str(), port)).await?;
    tcp.set_nodelay(true)?;
    let stream: Box<dyn Stream> = if secure {
        let default;
        let tls = match tls {
            Some(t) => t,
            None => {
                default = ClientTls::new(None, None)?;
                &default
            }
        };
        let name = tls.name.clone().unwrap_or(host);
        let server = ServerName::try_from(name).context("TLS server name")?;
        Box::new(TlsConnector::from(tls.config.clone()).connect(server, tcp).await.context("TLS handshake")?)
    } else {
        Box::new(tcp)
    };
    let (ws, _) = tokio_tungstenite::client_async(req, stream).await?;
    Ok(ws)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    struct Pki {
        dir: PathBuf,
    }

    /// A CA and a server certificate for `tolmach.test.svc` (not for 127.0.0.1).
    fn pki() -> Pki {
        let dir = std::env::temp_dir().join(format!("tolmach-tls-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["tolmach.test.svc".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &rcgen::Issuer::new(ca_params, ca_key))
            .unwrap();
        std::fs::write(dir.join("ca.crt"), ca.pem()).unwrap();
        std::fs::write(dir.join("tls.crt"), leaf.pem()).unwrap();
        std::fs::write(dir.join("tls.key"), leaf_key.serialize_pem()).unwrap();
        Pki { dir }
    }

    #[tokio::test]
    async fn wss_with_peer_name_verification() {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let p = pki();
        let s = |f: &str| p.dir.join(f).display().to_string();
        let settings = TlsSettings {
            cert_file: s("tls.crt"),
            key_file: s("tls.key"),
            ca_file: Some(s("ca.crt")),
            peer_name: None,
        };
        let app = Router::new().route(
            "/ws",
            axum::routing::get(|ws: axum::extract::ws::WebSocketUpgrade| async {
                ws.on_upgrade(|mut socket| async move {
                    let _ = socket.send(axum::extract::ws::Message::Text("hello over tls".into())).await;
                })
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_stop, rx) = watch::channel(false);
        tokio::spawn(serve_tls(listener, app, server_config(&settings).unwrap(), rx));

        // A replica: dials the IP, verifies the service name.
        let peer = ClientTls::new(Some(&s("ca.crt")), Some("tolmach.test.svc".into())).unwrap();
        let mut ws = connect(&format!("wss://{addr}/ws"), Some("tok"), Some(&peer)).await.unwrap();
        match ws.next().await {
            Some(Ok(Message::Text(t))) => assert_eq!(t.as_str(), "hello over tls"),
            other => panic!("{other:?}"),
        }
        // Without the name override the IP does not match the certificate: refused.
        let by_ip = ClientTls::new(Some(&s("ca.crt")), None).unwrap();
        assert!(connect(&format!("wss://{addr}/ws"), None, Some(&by_ip)).await.is_err());
        // Without our CA the chain is unknown: refused.
        let web = ClientTls::new(None, Some("tolmach.test.svc".into())).unwrap();
        assert!(connect(&format!("wss://{addr}/ws"), None, Some(&web)).await.is_err());
        // And plain WebSocket to a TLS port fails.
        assert!(connect(&format!("ws://{addr}/ws"), None, None).await.is_err());
    }
}

#[cfg(test)]
mod connect_tests {
    use super::*;

    #[tokio::test]
    async fn a_peer_that_accepts_and_never_answers_times_out() {
        // TCP succeeds from the listen backlog; the upgrade is never answered.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("ws://{}/ws", silent.local_addr().unwrap());
        let started = std::time::Instant::now();
        let err =
            connect_within(Duration::from_millis(300), &url, None, None).await.err().expect("no answer, no socket");
        assert!(format!("{err:#}").contains("connect timeout"), "{err:#}");
        assert!(started.elapsed() < Duration::from_secs(2));
        drop(silent);
    }
}
