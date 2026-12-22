//! The `tolmach` command line: FIX sessions in, quotes and orders over WebSocket.
//!
//! ```text
//! tolmach serve  -c tolmach.toml     run the gateway
//! tolmach check  -c tolmach.toml     validate config and credentials, build every session
//! tolmach watch  ws://host:8080/ws   print quotes and measure end-to-end latency
//! ```

use crate::{auth, config, forward, relay, telemetry, ws};

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use tokio::sync::watch;
use tolmach_engine::coord::LeaseTiming;
use tolmach_engine::driver::DriverOptions;
use tolmach_engine::{Coordinator, Hub, LocalCoordinator, SessionDriver};
use tolmach_model::InstrumentKey;
use tolmach_venue::{Registry, Role};
use tracing::{error, info};

use crate::config::{Config, CoordinationMode};

#[derive(Parser)]
#[command(name = "tolmach", version, about = "FIX gateway: venue sessions in, normalised quotes out over WebSocket")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the gateway.
    Serve {
        #[arg(short, long, env = "TOLMACH_CONFIG", default_value = "tolmach.toml")]
        config: PathBuf,
        /// Log as JSON lines (for log shippers).
        #[arg(long, env = "TOLMACH_LOG_JSON")]
        log_json: bool,
    },
    /// Validate the config: parse it, load every credential, build every session.
    Check {
        #[arg(short, long, env = "TOLMACH_CONFIG", default_value = "tolmach.toml")]
        config: PathBuf,
    },
    /// Subscribe to a running gateway and print quotes with their latency.
    Watch {
        #[arg(default_value = "ws://127.0.0.1:8080/ws")]
        url: String,
        /// File with a bearer token (needed when the gateway uses tokens).
        #[arg(long, env = "TOLMACH_TOKEN_FILE")]
        token_file: Option<PathBuf>,
        /// CA to verify a wss:// gateway by (default: the public web roots).
        #[arg(long, env = "TOLMACH_CA_FILE")]
        ca_file: Option<PathBuf>,
        /// Instrument keys (`venue:SYMBOL`), default all.
        #[arg(short, long)]
        keys: Vec<String>,
        /// Stop after this many seconds and print a latency summary.
        #[arg(long)]
        seconds: Option<u64>,
        /// Print only the summary.
        #[arg(long)]
        quiet: bool,
    },
    /// Serve the live quote page from a running gateway: subscribe with a token, show the
    /// quotes to browsers. The token stays here, and the page is read-only.
    View {
        #[arg(default_value = "ws://127.0.0.1:8080/ws")]
        url: String,
        /// File with a bearer token (needed when the gateway uses tokens).
        #[arg(long, env = "TOLMACH_TOKEN_FILE")]
        token_file: Option<PathBuf>,
        /// CA to verify a wss:// gateway by (default: the public web roots).
        #[arg(long, env = "TOLMACH_CA_FILE")]
        ca_file: Option<PathBuf>,
        /// Instrument keys (`venue:SYMBOL`), default all the token may read.
        #[arg(short, long)]
        keys: Vec<String>,
        /// Where browsers connect.
        #[arg(long, env = "TOLMACH_VIEW_LISTEN", default_value = "127.0.0.1:8081")]
        listen: std::net::SocketAddr,
        /// Log as JSON lines (for log shippers).
        #[arg(long, env = "TOLMACH_LOG_JSON")]
        log_json: bool,
    },
    /// Tokens for `[[auth.token]]`.
    Token {
        #[command(subcommand)]
        cmd: TokenCmd,
    },
    /// Place or cancel an order through a running gateway and print what comes back.
    Order {
        #[arg(long, default_value = "ws://127.0.0.1:8080/ws")]
        url: String,
        #[arg(long, env = "TOLMACH_TOKEN_FILE")]
        token_file: PathBuf,
        /// CA to verify a wss:// gateway by (default: the public web roots).
        #[arg(long, env = "TOLMACH_CA_FILE")]
        ca_file: Option<PathBuf>,
        #[command(subcommand)]
        cmd: OrderCmd,
        /// Seconds to wait for venue answers.
        #[arg(long, default_value_t = 15, global = true)]
        wait: u64,
    },
}

#[derive(Subcommand)]
enum TokenCmd {
    /// Print a new random token and the SHA-256 to put in the config.
    New,
}

#[derive(Subcommand)]
enum OrderCmd {
    Place {
        #[arg(long)]
        client_id: String,
        #[arg(long)]
        venue: String,
        #[arg(long)]
        symbol: String,
        /// buy or sell
        #[arg(long)]
        side: String,
        #[arg(long)]
        qty: String,
        /// limit or market
        #[arg(long, default_value = "limit")]
        r#type: String,
        #[arg(long)]
        price: Option<String>,
        /// gtc, ioc, fok, day
        #[arg(long)]
        tif: Option<String>,
    },
    Cancel {
        #[arg(long)]
        client_id: String,
    },
    /// List this token's orders.
    List,
}

/// The venues bundled with tolmach.
pub fn default_registry() -> Registry {
    let mut r = Registry::new();
    r.register(tolmach_venue_lmax::Lmax::arc());
    r.register(tolmach_venue_binance::Binance::arc());
    r.register(tolmach_venue_deribit::Deribit::arc());
    r
}

/// Runs the `tolmach` command line with the bundled venues plus whatever `extend` registers.
/// A build with private venue plugins is one line:
/// `tolmach_server::cli::main(|r| { r.register(MyVenue::arc()); })`.
pub fn main(extend: impl FnOnce(&mut Registry)) -> Result<()> {
    let mut reg = default_registry();
    extend(&mut reg);
    let cli = Cli::parse();
    // Logging starts before the runtime and the exporter stops after it, so the last spans of
    // a shutdown are flushed. Only `serve` exports spans.
    let telemetry = match &cli.cmd {
        Cmd::Serve { log_json, .. } => Some(telemetry::init(*log_json, true)),
        Cmd::Check { .. } => Some(telemetry::init(false, false)),
        Cmd::View { log_json, .. } => Some(telemetry::init(*log_json, false)),
        _ => None,
    };
    let res = tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run(cli, reg));
    if let Some(t) = telemetry {
        t.shutdown();
    }
    res
}

async fn run(cli: Cli, reg: Registry) -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    match cli.cmd {
        Cmd::Serve { config, .. } => serve(Config::load(&config)?, &reg).await,
        Cmd::Check { config } => check(Config::load(&config)?, &reg),
        Cmd::Watch { url, token_file, ca_file, keys, seconds, quiet } => {
            watch_cmd(url, token_file, ca_file, keys, seconds, quiet).await
        }
        Cmd::View { url, token_file, ca_file, keys, listen, .. } => {
            view_cmd(url, token_file, ca_file, keys, listen).await
        }
        Cmd::Token { cmd: TokenCmd::New } => {
            let (token, hash) = auth::new_token();
            println!("token:  {token}");
            println!("sha256: {hash}");
            eprintln!("Give the token to the client; put only the sha256 in [[auth.token]].");
            Ok(())
        }
        Cmd::Order { url, token_file, ca_file, cmd, wait } => order_cmd(url, token_file, ca_file, cmd, wait).await,
    }
}

fn check(cfg: Config, reg: &Registry) -> Result<()> {
    // Tokens as serve would load them, tokens_file included: unique names, readable files.
    let tokens = auth::Authenticator::from_config(&cfg.auth).context("auth")?;
    match &cfg.auth.tokens_file {
        Some(f) => println!("auth: {:?}, {} tokens (with {f})", cfg.auth.mode, tokens.len()),
        None => println!("auth: {:?}, {} tokens", cfg.auth.mode, tokens.len()),
    }
    for s in &cfg.sessions {
        if !s.enabled {
            println!("{}: disabled", s.name);
            continue;
        }
        let spec = s.to_spec(&cfg.identity())?;
        let venue = reg
            .get(&s.venue)
            .with_context(|| format!("session {}: unknown venue {} (known: {:?})", s.name, s.venue, reg.ids()))?;
        let parts = venue.session(&spec.settings).with_context(|| format!("session {}", s.name))?;
        if spec.settings.role == Role::MarketData {
            let reqs = venue.market_data(&spec.settings)?.subscribe(&spec.symbols)?;
            println!(
                "{}: {} {} → {}:{} ({} subscriptions, heartbeat {:?})",
                s.name,
                s.venue,
                s.role,
                s.host,
                s.port,
                reqs.len(),
                parts.config.heartbeat
            );
        } else {
            venue.orders(&spec.settings)?;
            println!("{}: {} {} → {}:{}", s.name, s.venue, s.role, s.host, s.port);
        }
    }
    println!("config OK ({} sessions, coordination {:?})", cfg.sessions.len(), cfg.coordination.mode);
    Ok(())
}

async fn coordinator(cfg: &Config) -> Result<Arc<dyn Coordinator>> {
    let identity = cfg.identity();
    Ok(match cfg.coordination.mode {
        CoordinationMode::Single => LocalCoordinator::new(identity),
        CoordinationMode::Kubernetes => {
            #[cfg(feature = "kubernetes")]
            {
                let c = &cfg.coordination;
                let timing = LeaseTiming {
                    duration: Duration::from_secs(c.lease_duration_secs),
                    renew_every: Duration::from_secs(c.renew_every_secs),
                    retry_every: Duration::from_secs(c.retry_every_secs),
                };
                Arc::new(
                    tolmach_coord_k8s::K8sLeases::connect(
                        c.namespace.clone(),
                        c.lease_prefix.clone(),
                        identity,
                        cfg.server.advertise.clone(),
                        timing,
                    )
                    .await?,
                )
            }
            #[cfg(not(feature = "kubernetes"))]
            {
                let _ = LeaseTiming::default();
                bail!("this build has no Kubernetes support (feature `kubernetes`)")
            }
        }
    })
}

async fn serve(cfg: Config, reg: &Registry) -> Result<()> {
    // Bind first: fail before logging on to any venue.
    let listener = tokio::net::TcpListener::bind(&cfg.server.listen)
        .await
        .with_context(|| format!("binding {}", cfg.server.listen))?;
    let coord = coordinator(&cfg).await?;
    let hub = Hub::new(cfg.server.client_lag);
    let authenticator = auth::LiveAuth::load(&cfg.auth)?;
    let relay_token = match &cfg.server.relay_token_file {
        Some(f) => Some(
            std::fs::read_to_string(config::expand_home(f))
                .with_context(|| format!("relay token {f}"))?
                .trim()
                .to_string(),
        ),
        None => None,
    };
    let store: Arc<dyn tolmach_engine::OrderStore> = match cfg.orders.store {
        config::StoreKind::Memory => Arc::new(tolmach_engine::MemoryOrderStore::new()),
        config::StoreKind::Postgres => {
            #[cfg(feature = "postgres")]
            {
                let url = cfg
                    .orders
                    .postgres_url
                    .as_ref()
                    .context("orders.store = \"postgres\" needs orders.postgres_url")?
                    .load()?;
                // The database may start after us (a fresh cluster, a restart): retry for a minute.
                let mut attempt = 0u32;
                loop {
                    let tls = cfg.orders.postgres_tls || cfg.orders.postgres_ca_file.is_some();
                    let ca = match &cfg.orders.postgres_ca_file {
                        Some(f) => Some(std::fs::read(config::expand_home(f)).with_context(|| format!("reading {f}"))?),
                        None => None,
                    };
                    let connected = if tls {
                        tolmach_store_pg::PgOrderStore::connect_tls(url.expose(), ca.as_deref()).await
                    } else {
                        tolmach_store_pg::PgOrderStore::connect(url.expose()).await
                    };
                    match connected {
                        Ok(s) => break Arc::new(s),
                        Err(e) if attempt < 30 => {
                            attempt += 1;
                            tracing::warn!(error = %e, attempt, "order store not reachable yet");
                            tokio::time::sleep(Duration::from_secs(2)).await;
                        }
                        Err(e) => return Err(e).context("connecting to the order store"),
                    }
                }
            }
            #[cfg(not(feature = "postgres"))]
            bail!("this build has no Postgres support (feature `postgres`)")
        }
    };
    let router = tolmach_engine::OrderRouter::new(store, &cfg.identity());
    if let Some(s) = cfg.orders.ack_timeout_seconds {
        router.set_ack_timeout(std::time::Duration::from_secs(s));
    }
    // Replicas talk TLS to each other when the server does, verifying the service name.
    let peer_tls = match &cfg.server.tls {
        Some(t) => {
            if cfg.coordination.mode == CoordinationMode::Kubernetes && t.peer_name.is_none() {
                bail!("server.tls.peer_name is needed with Kubernetes coordination: replicas verify each other by it");
            }
            Some(crate::tls::ClientTls::new(t.ca_file.as_deref(), t.peer_name.clone())?)
        }
        None => None,
    };
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut statuses = Vec::new();
    let mut session_metrics = Vec::new();
    let mut tasks = Vec::new();
    for s in cfg.sessions.iter().filter(|s| {
        if !s.enabled {
            info!(session = %s.name, "disabled in the configuration: not started");
        }
        s.enabled
    }) {
        let spec = s.to_spec(&cfg.identity())?;
        let venue = reg.get(&s.venue).with_context(|| format!("unknown venue {}", s.venue))?;
        let keys: Vec<InstrumentKey> = spec
            .symbols
            .iter()
            .map(|sym| InstrumentKey { venue: spec.settings.venue.clone(), symbol: sym.clone() })
            .collect();
        // Market data from a venue that allows concurrent sessions needs no leader: every
        // replica keeps its own session (hot-hot), so losing one costs no gap at all.
        let concurrent = venue.session(&spec.settings).map(|p| p.capabilities.concurrent_sessions).unwrap_or(false);
        let independent = match s.ha {
            config::HaMode::Lease => false,
            config::HaMode::Independent => true,
            config::HaMode::Auto => concurrent && s.role == Role::MarketData,
        };
        if s.ha == config::HaMode::Independent && !concurrent {
            bail!("session {}: ha = \"independent\" but venue {} allows one session at a time", s.name, s.venue);
        }
        if independent && s.role == Role::Orders {
            bail!("session {}: order sessions need a single leader (ha = \"lease\")", s.name);
        }
        let session_coord: Arc<dyn Coordinator> =
            if independent { LocalCoordinator::new(cfg.identity()) } else { coord.clone() };
        let (driver, handle) = SessionDriver::new(spec, venue, hub.clone(), session_coord, DriverOptions::default())
            .with_context(|| format!("session {}", s.name))?;
        if independent && cfg.coordination.mode == CoordinationMode::Kubernetes {
            info!(session = %s.name, "hot-hot: this replica keeps its own session");
        }
        statuses.push(handle.status.clone());
        session_metrics.push(ws::SessionMetrics {
            session: s.name.clone(),
            venue: s.venue.clone(),
            wire_latency: handle.wire_latency.clone(),
            counters: handle.counters.clone(),
            schedule: handle.schedule.clone(),
        });
        if let Some(tx) = handle.orders.clone() {
            let reconciler =
                reg.get(&s.venue).and_then(|v| v.reconciler(&s.to_spec(&cfg.identity()).ok()?.settings).ok().flatten());
            router.attach(&s.venue, tx, handle.order_events.subscribe(), handle.status.clone(), reconciler);
            if let Some(v) = reg.get(&s.venue) {
                router.set_cl_ord_id_format(&s.venue, v.cl_ord_id_format());
            }
            if cfg.coordination.mode == CoordinationMode::Kubernetes {
                let f = forward::WsForwarder::start(
                    &s.venue,
                    handle.status.clone(),
                    router.clone(),
                    cfg.server.advertise.clone(),
                    relay_token.clone(),
                    peer_tls.clone(),
                    stop_rx.clone(),
                );
                router.set_forwarder(&s.venue, f);
            }
        }
        tasks.push(tokio::spawn(driver.run(stop_rx.clone())));
        if cfg.coordination.mode == CoordinationMode::Kubernetes && s.role == Role::MarketData && !independent {
            tasks.push(tokio::spawn(relay::run(
                keys,
                handle.status.clone(),
                hub.clone(),
                cfg.server.advertise.clone(),
                relay_token.clone(),
                peer_tls.clone(),
                stop_rx.clone(),
            )));
        }
    }
    let state = Arc::new(ws::AppState {
        hub: hub.clone(),
        sessions: statuses,
        metrics: Default::default(),
        serving: false.into(),
        identity: cfg.identity(),
        auth: authenticator,
        orders: router,
        session_metrics,
        fanout_latency: Default::default(),
    });
    if auth::LiveAuth::reloadable(&cfg.auth) {
        tasks.push(tokio::spawn(state.auth.clone().watch(cfg.auth.clone(), stop_rx.clone())));
    }
    info!(listen = %cfg.server.listen, identity = %cfg.identity(), sessions = cfg.sessions.len(), "tolmach serving");
    state.serving.store(true, Ordering::Release);
    let app = ws::router(state.clone());
    let mut stop_for_http = stop_rx.clone();
    let server = match &cfg.server.tls {
        Some(t) => {
            info!("serving HTTPS/WSS");
            tokio::spawn(crate::tls::serve_tls(listener, app, crate::tls::server_config(t)?, stop_rx.clone()))
        }
        None => tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = stop_for_http.changed().await;
                })
                .await;
        }),
    };
    shutdown_signal().await;
    info!("shutting down: logging out of venues");
    state.serving.store(false, Ordering::Release);
    let _ = stop_tx.send(true);
    let all = futures_util::future::join_all(tasks);
    if tokio::time::timeout(Duration::from_secs(8), all).await.is_err() {
        error!("sessions did not stop within 8 s");
    }
    let _ = tokio::time::timeout(Duration::from_secs(2), server).await;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        if let Ok(mut s) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            s.recv().await;
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}

async fn connect(url: &str, token_file: Option<&PathBuf>, ca_file: Option<&PathBuf>) -> Result<crate::tls::Ws> {
    let token = match token_file {
        Some(f) => {
            Some(std::fs::read_to_string(f).with_context(|| format!("token file {}", f.display()))?.trim().to_string())
        }
        None => None,
    };
    let tls = match ca_file {
        Some(f) => Some(crate::tls::ClientTls::new(Some(&f.display().to_string()), None)?),
        None => None,
    };
    crate::tls::connect(url, token.as_deref(), tls.as_ref()).await.with_context(|| format!("connecting to {url}"))
}

async fn order_cmd(url: String, token_file: PathBuf, ca_file: Option<PathBuf>, cmd: OrderCmd, wait: u64) -> Result<()> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let mut ws = connect(&url, Some(&token_file), ca_file.as_ref()).await?;
    let (op, client_id) = match cmd {
        OrderCmd::Place { client_id, venue, symbol, side, qty, r#type, price, tif } => (
            serde_json::json!({"op":"place","client_id":client_id,"venue":venue,"symbol":symbol,"side":side,
                               "qty":qty,"type":r#type,"price":price,"tif":tif}),
            Some(client_id),
        ),
        OrderCmd::Cancel { client_id } => (serde_json::json!({"op":"cancel","client_id":client_id}), Some(client_id)),
        OrderCmd::List => (serde_json::json!({"op":"orders"}), None),
    };
    ws.send(Message::Text(op.to_string().into())).await?;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(wait);
    while let Ok(Some(m)) = tokio::time::timeout_at(deadline, ws.next()).await {
        let Message::Text(t) = m? else { continue };
        let v: serde_json::Value = serde_json::from_str(t.as_str())?;
        let kind = v["type"].as_str().unwrap_or_default();
        if matches!(kind, "status" | "quote") {
            continue;
        }
        if client_id.is_some() && v["client_id"].as_str() != client_id.as_deref() {
            continue;
        }
        println!("{} {}", chrono::Utc::now().format("%H:%M:%S%.3f"), t.as_str());
        let final_status = matches!(v["status"].as_str(), Some("filled" | "canceled" | "rejected" | "expired"));
        if kind == "orders" || kind == "error" || kind == "rejected" || kind == "cancel_rejected" || final_status {
            break;
        }
    }
    Ok(())
}

async fn view_cmd(
    url: String,
    token_file: Option<PathBuf>,
    ca_file: Option<PathBuf>,
    keys: Vec<String>,
    listen: std::net::SocketAddr,
) -> Result<()> {
    use crate::view::{ViewOptions, ViewState, follow, router};
    let token = match &token_file {
        Some(f) => {
            Some(std::fs::read_to_string(f).with_context(|| format!("token file {}", f.display()))?.trim().to_string())
        }
        None => None,
    };
    let tls = match &ca_file {
        Some(f) => Some(crate::tls::ClientTls::new(Some(&f.display().to_string()), None)?),
        None => None,
    };
    let st = Arc::new(ViewState::default());
    tokio::spawn(follow(st.clone(), ViewOptions { upstream: url.clone(), token, tls, keys }));
    let listener = tokio::net::TcpListener::bind(listen).await.with_context(|| format!("binding {listen}"))?;
    info!(%listen, upstream = %url, "serving the live page");
    axum::serve(listener, router(st)).with_graceful_shutdown(shutdown_signal()).await?;
    Ok(())
}

async fn watch_cmd(
    url: String,
    token_file: Option<PathBuf>,
    ca_file: Option<PathBuf>,
    keys: Vec<String>,
    seconds: Option<u64>,
    quiet: bool,
) -> Result<()> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let mut ws = connect(&url, token_file.as_ref(), ca_file.as_ref()).await?;
    let keys = if keys.is_empty() { vec!["*".to_string()] } else { keys };
    ws.send(Message::Text(serde_json::json!({"op":"subscribe","keys":keys}).to_string().into())).await?;
    let deadline = seconds.map(|s| tokio::time::Instant::now() + Duration::from_secs(s));
    // Two latencies per quote: venue → tolmach (wire + decode) and tolmach → us (fan-out).
    let mut wire_ms: Vec<f64> = Vec::new();
    let mut fanout_ms: Vec<f64> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    loop {
        let next = match deadline {
            Some(d) => match tokio::time::timeout_at(d, ws.next()).await {
                Ok(m) => m,
                Err(_) => break,
            },
            None => ws.next().await,
        };
        let Some(m) = next else { bail!("connection closed") };
        let Message::Text(t) = m? else { continue };
        let now = chrono::Utc::now();
        let v: serde_json::Value = serde_json::from_str(t.as_str())?;
        if v["type"] == "quote" {
            let ts = |k: &str| v[k].as_str().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok());
            let recv = ts("recv_time");
            if let (Some(vt), Some(rt)) = (ts("venue_time"), recv) {
                wire_ms.push((rt - vt).num_microseconds().unwrap_or(0) as f64 / 1000.0);
            }
            let key = format!("{}:{}", v["venue"], v["symbol"]);
            // The first quote per instrument is the snapshot: its age is not latency.
            if !seen.insert(key)
                && let Some(rt) = recv
            {
                fanout_ms.push((now - rt.with_timezone(&chrono::Utc)).num_microseconds().unwrap_or(0) as f64 / 1000.0);
            }
            if !quiet {
                println!(
                    "{:<20} bid {:>14} ask {:>14}  venue→tolmach {:>8}  tolmach→here {:>7.3} ms",
                    format!("{}:{}", v["venue"].as_str().unwrap_or(""), v["symbol"].as_str().unwrap_or("")),
                    v["bid"].as_str().unwrap_or("-"),
                    v["ask"].as_str().unwrap_or("-"),
                    wire_ms.last().map(|x| format!("{x:.1} ms")).unwrap_or_default(),
                    fanout_ms.last().copied().unwrap_or_default()
                );
            }
        } else if !quiet {
            println!("{t}");
        }
    }
    let summary = |name: &str, v: &mut Vec<f64>| {
        if v.is_empty() {
            println!("{name}: no samples");
            return;
        }
        v.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let p = |q: f64| v[((v.len() - 1) as f64 * q) as usize];
        println!(
            "{name}: n={} p50={:.3} ms p90={:.3} ms p99={:.3} ms max={:.3} ms",
            v.len(),
            p(0.5),
            p(0.9),
            p(0.99),
            v[v.len() - 1]
        );
    };
    summary("venue → tolmach (wire + decode, clocks of venue and gateway)", &mut wire_ms);
    summary("tolmach → client (fan-out)", &mut fanout_ms);
    Ok(())
}
