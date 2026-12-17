//! `tolmach` — FIX sessions in, quotes out over WebSocket.
//!
//! ```text
//! tolmach serve  -c tolmach.toml     run the gateway
//! tolmach check  -c tolmach.toml     validate config and credentials, build every session
//! tolmach watch  ws://host:8080/ws   print quotes and measure end-to-end latency
//! ```

use tolmach_server::{config, relay, ws};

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
}

fn registry() -> Registry {
    let mut r = Registry::new();
    r.register(tolmach_venue_lmax::Lmax::arc());
    r.register(tolmach_venue_binance::Binance::arc());
    r
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    match Cli::parse().cmd {
        Cmd::Serve { config, log_json } => {
            init_tracing(log_json);
            serve(Config::load(&config)?).await
        }
        Cmd::Check { config } => {
            init_tracing(false);
            check(Config::load(&config)?)
        }
        Cmd::Watch { url, keys, seconds, quiet } => watch_cmd(url, keys, seconds, quiet).await,
    }
}

fn init_tracing(json: bool) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    let b = tracing_subscriber::fmt().with_env_filter(filter);
    if json { b.json().init() } else { b.init() }
}

fn check(cfg: Config) -> Result<()> {
    let reg = registry();
    for s in &cfg.sessions {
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

async fn serve(cfg: Config) -> Result<()> {
    // Bind first: fail before logging on to any venue.
    let listener = tokio::net::TcpListener::bind(&cfg.server.listen)
        .await
        .with_context(|| format!("binding {}", cfg.server.listen))?;
    let reg = registry();
    let coord = coordinator(&cfg).await?;
    let hub = Hub::new(cfg.server.client_lag);
    let (stop_tx, stop_rx) = watch::channel(false);
    let mut statuses = Vec::new();
    let mut tasks = Vec::new();
    for s in &cfg.sessions {
        let spec = s.to_spec(&cfg.identity())?;
        let venue = reg.get(&s.venue).with_context(|| format!("unknown venue {}", s.venue))?;
        let keys: Vec<InstrumentKey> = spec
            .symbols
            .iter()
            .map(|sym| InstrumentKey { venue: spec.settings.venue.clone(), symbol: sym.clone() })
            .collect();
        let (driver, handle) = SessionDriver::new(spec, venue, hub.clone(), coord.clone(), DriverOptions::default())
            .with_context(|| format!("session {}", s.name))?;
        statuses.push(handle.status.clone());
        tasks.push(tokio::spawn(driver.run(stop_rx.clone())));
        if cfg.coordination.mode == CoordinationMode::Kubernetes && s.role == Role::MarketData {
            tasks.push(tokio::spawn(relay::run(
                keys,
                handle.status.clone(),
                hub.clone(),
                cfg.server.advertise.clone(),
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
    });
    info!(listen = %cfg.server.listen, identity = %cfg.identity(), sessions = cfg.sessions.len(), "tolmach serving");
    state.serving.store(true, Ordering::Release);
    let app = ws::router(state.clone());
    let mut stop_for_http = stop_rx.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = stop_for_http.changed().await;
            })
            .await
    });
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

async fn watch_cmd(url: String, keys: Vec<String>, seconds: Option<u64>, quiet: bool) -> Result<()> {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    let (mut ws, _) = tokio_tungstenite::connect_async(&url).await.with_context(|| format!("connecting to {url}"))?;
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
