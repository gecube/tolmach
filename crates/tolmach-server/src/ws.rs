//! HTTP and WebSocket front: many clients, near real time.
//!
//! Protocol (JSON text frames):
//! * client → `{"op":"subscribe","keys":["lmax:EUR/USD","binance:BTC/USDT"]}` (`"*"` = all),
//!   `{"op":"unsubscribe","keys":[...]}`, `{"op":"list"}`, `{"op":"ping","id":1}`
//! * server → `{"type":"quote",...}` (snapshot first, then every update),
//!   `{"type":"status",...}` per feed, `{"type":"subscribed","keys":[...],"unknown":[...]}`,
//!   `{"type":"instruments","keys":[...]}`, `{"type":"pong",...}`, `{"type":"error",...}`
//!
//! Each update is pushed the moment it is decoded: no polling, no batching timer. A client
//! that cannot keep up skips to the newest quote per instrument instead of slowing others.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use axum::extract::State;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::watch;
use tokio_stream::StreamMap;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tolmach_engine::{Hub, SessionStatus};
use tolmach_model::InstrumentKey;

#[derive(Default)]
pub struct Metrics {
    pub ws_clients: AtomicI64,
    pub ws_messages: AtomicU64,
    pub ws_conflated: AtomicU64,
}

pub struct AppState {
    pub hub: Arc<Hub>,
    pub sessions: Vec<watch::Receiver<SessionStatus>>,
    pub metrics: Metrics,
    pub serving: AtomicBool,
    pub identity: String,
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(index))
        .route("/ws", get(ws_upgrade))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/v1/quotes", get(quotes))
        .route("/v1/status", get(status))
        .with_state(state)
}

async fn index() -> Html<&'static str> {
    Html(include_str!("index.html"))
}

async fn readyz(State(st): State<Arc<AppState>>) -> Response {
    if st.serving.load(Ordering::Acquire) {
        (StatusCode::OK, "ready").into_response()
    } else {
        (StatusCode::SERVICE_UNAVAILABLE, "starting").into_response()
    }
}

async fn quotes(State(st): State<Arc<AppState>>) -> Response {
    let mut body = Vec::from(&b"["[..]);
    let mut first = true;
    for k in st.hub.keys() {
        if let Some(u) = st.hub.latest(&k) {
            if !first {
                body.push(b',');
            }
            first = false;
            body.extend_from_slice(&u.json);
        }
    }
    body.push(b']');
    ([(header::CONTENT_TYPE, "application/json")], body).into_response()
}

async fn status(State(st): State<Arc<AppState>>) -> Response {
    let sessions: Vec<SessionStatus> = st.sessions.iter().map(|r| r.borrow().clone()).collect();
    Json(serde_json::json!({
        "identity": st.identity,
        "sessions": sessions,
        "feeds": st.hub.status_snapshot(),
    }))
    .into_response()
}

async fn metrics(State(st): State<Arc<AppState>>) -> Response {
    use std::fmt::Write;
    let mut s = String::new();
    let m = &st.metrics;
    let _ = writeln!(
        s,
        "# TYPE tolmach_quotes_published_total counter\ntolmach_quotes_published_total {}",
        st.hub.published_total()
    );
    let _ = writeln!(s, "# TYPE tolmach_ws_clients gauge\ntolmach_ws_clients {}", m.ws_clients.load(Ordering::Relaxed));
    let _ = writeln!(
        s,
        "# TYPE tolmach_ws_messages_total counter\ntolmach_ws_messages_total {}",
        m.ws_messages.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_ws_conflated_total counter\ntolmach_ws_conflated_total {}",
        m.ws_conflated.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_session_ready gauge\n# TYPE tolmach_session_leader gauge\n# TYPE tolmach_session_quotes_total counter"
    );
    for r in &st.sessions {
        let x = r.borrow();
        let l = format!("session=\"{}\",venue=\"{}\"", x.session, x.venue);
        let _ = writeln!(s, "tolmach_session_ready{{{l}}} {}", u8::from(x.state == "ready"));
        let _ =
            writeln!(s, "tolmach_session_leader{{{l}}} {}", u8::from(x.role == tolmach_engine::ReplicaRole::Leader));
        let _ = writeln!(s, "tolmach_session_quotes_total{{{l}}} {}", x.quotes);
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], s).into_response()
}

async fn ws_upgrade(ws: WebSocketUpgrade, State(st): State<Arc<AppState>>) -> Response {
    ws.on_upgrade(move |socket| client(socket, st))
}

#[derive(Deserialize)]
struct Op {
    op: String,
    #[serde(default)]
    keys: Vec<String>,
    #[serde(default)]
    id: Option<serde_json::Value>,
}

fn parse_key(k: &str) -> Option<InstrumentKey> {
    let (v, s) = k.split_once(':')?;
    Some(InstrumentKey::new(v, s))
}

fn text(b: &bytes::Bytes) -> Message {
    // Hub payloads are produced by serde_json, so they are valid UTF-8.
    Message::Text(Utf8Bytes::try_from(b.clone()).unwrap_or_default())
}

fn json(v: serde_json::Value) -> Message {
    Message::Text(v.to_string().into())
}

async fn client(socket: WebSocket, st: Arc<AppState>) {
    st.metrics.ws_clients.fetch_add(1, Ordering::Relaxed);
    let (mut tx, mut rx) = socket.split();
    let mut streams: StreamMap<InstrumentKey, BroadcastStream<Arc<tolmach_engine::QuoteUpdate>>> = StreamMap::new();
    let mut status_rx = st.hub.status();
    let mut ok = true;
    for f in st.hub.status_snapshot() {
        ok &= tx.send(json(serde_json::json!({"type":"status","feed":f}))).await.is_ok();
    }
    while ok {
        tokio::select! {
            m = rx.next() => {
                let Some(Ok(m)) = m else { break };
                let Message::Text(t) = m else {
                    if matches!(m, Message::Close(_)) { break }
                    continue;
                };
                let op: Op = match serde_json::from_str(t.as_str()) {
                    Ok(op) => op,
                    Err(e) => { ok = tx.send(json(serde_json::json!({"type":"error","error":e.to_string()}))).await.is_ok(); continue; }
                };
                match op.op.as_str() {
                    "subscribe" => {
                        let keys: Vec<InstrumentKey> = if op.keys.iter().any(|k| k == "*") {
                            st.hub.keys()
                        } else {
                            op.keys.iter().filter_map(|k| parse_key(k)).collect()
                        };
                        let mut known = Vec::new();
                        let mut unknown: Vec<String> = op.keys.iter().filter(|k| *k != "*" && parse_key(k).is_none()).cloned().collect();
                        for k in keys {
                            match st.hub.subscribe(&k) {
                                Some((latest, live)) => {
                                    if let Some(u) = latest {
                                        ok &= tx.send(text(&u.json)).await.is_ok();
                                    }
                                    streams.insert(k.clone(), BroadcastStream::new(live));
                                    known.push(k.to_string());
                                }
                                None => unknown.push(k.to_string()),
                            }
                        }
                        ok &= tx.send(json(serde_json::json!({"type":"subscribed","keys":known,"unknown":unknown}))).await.is_ok();
                    }
                    "unsubscribe" => {
                        for k in op.keys.iter().filter_map(|k| parse_key(k)) {
                            streams.remove(&k);
                        }
                    }
                    "list" => {
                        let keys: Vec<String> = st.hub.keys().iter().map(|k| k.to_string()).collect();
                        ok = tx.send(json(serde_json::json!({"type":"instruments","keys":keys}))).await.is_ok();
                    }
                    "ping" => {
                        ok = tx.send(json(serde_json::json!({"type":"pong","id":op.id,"time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)}))).await.is_ok();
                    }
                    other => {
                        ok = tx.send(json(serde_json::json!({"type":"error","error":format!("unknown op {other}")}))).await.is_ok();
                    }
                }
            }
            Some(first) = streams.next(), if !streams.is_empty() => {
                // Write everything that is already waiting, then flush once: one syscall per
                // burst instead of one per message, and no added delay when idle.
                let mut next = Some(first);
                let mut n = 0;
                while let Some((key, item)) = next.take() {
                    let msg = match item {
                        Ok(u) => Some(text(&u.json)),
                        Err(BroadcastStreamRecvError::Lagged(skipped)) => {
                            // Too slow: skip to the newest quote for this instrument.
                            st.metrics.ws_conflated.fetch_add(skipped, Ordering::Relaxed);
                            st.hub.latest(&key).map(|u| text(&u.json))
                        }
                    };
                    if let Some(m) = msg {
                        if tx.feed(m).await.is_err() { ok = false; break; }
                        n += 1;
                    }
                    if n >= 512 { break; }
                    next = streams.next().now_or_never().flatten();
                }
                st.metrics.ws_messages.fetch_add(n, Ordering::Relaxed);
                ok &= tx.flush().await.is_ok();
            }
            Ok(()) = status_rx.changed() => {
                let feeds: Vec<_> = status_rx.borrow_and_update().values().cloned().collect();
                for f in feeds {
                    ok &= tx.send(json(serde_json::json!({"type":"status","feed":f}))).await.is_ok();
                }
            }
        }
    }
    st.metrics.ws_clients.fetch_sub(1, Ordering::Relaxed);
}
