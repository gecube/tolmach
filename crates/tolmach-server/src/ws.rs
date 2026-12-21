//! HTTP and WebSocket front: many clients, near real time, with tokens and entitlements.
//!
//! Protocol (JSON text frames):
//! * client → `{"op":"subscribe","keys":["lmax:EUR/USD","binance:BTC/USDT"],"req_id":7}` (`"*"` =
//!   all the token may see; `req_id` optional, echoed in the reply), `{"op":"unsubscribe","keys":[...]}`, `{"op":"list"}`,
//!   `{"op":"ping","id":1}`;
//!   orders: `{"op":"place","client_id":"c1","venue":"binance","symbol":"BTC/USDT",
//!   "side":"buy","qty":"0.001","type":"limit","price":"30000","tif":"gtc"}`,
//!   `{"op":"cancel","client_id":"c1"}`, `{"op":"orders"}` (the token's own orders, and those of
//!   the owners its `see_orders` names, each with its `owner`)
//! * server → `{"type":"quote",...}` (snapshot first, then every update),
//!   `{"type":"status",...}` per feed, `{"type":"subscribed","req_id":..,"keys":[...],
//!   "unknown":[...],"denied":[...]}` (the `req_id` of the subscribe, if it had one), `{"type":"instruments",...}`, `{"type":"pong",...}`,
//!   `{"type":"ack",...}`, `{"type":"execution"|"rejected"|"cancel_rejected",...}`,
//!   `{"type":"orders",...}`, `{"type":"error",...}`; another owner's order update, for a token
//!   that may see it: `{"type":"order_feed","owner":"..","venue":"..","update":{..}}`
//!
//! When the token's rights change or it is removed while connected (see [`crate::auth`]), the
//! server closes the connection with code 4001; reconnecting picks up the new rights.
//!
//! Each update is pushed the moment it is decoded: no polling, no batching timer. A client
//! that cannot keep up skips to the newest quote per instrument instead of slowing others.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};

use axum::extract::State;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{FutureExt, SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde::Deserialize;
use tokio::sync::{broadcast, watch};
use tokio_stream::StreamMap;
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;
use tolmach_engine::{Hub, OrderRouter, Placed, SessionStatus};
use tolmach_model::order::{NewOrder, OrdType, Side, TimeInForce};
use tolmach_model::{InstrumentKey, Symbol, VenueId};
use tracing::Instrument;
use tracing::info;

use crate::auth::{AuthMode, LiveAuth, Principal, SUBPROTOCOL};
use crate::telemetry;

#[derive(Default)]
pub struct Metrics {
    pub ws_clients: AtomicI64,
    pub ws_messages: AtomicU64,
    pub ws_conflated: AtomicU64,
    pub ws_auth_failures: AtomicU64,
    /// Connections closed because their token was removed or its rights changed.
    pub ws_revoked: AtomicU64,
}

pub struct AppState {
    pub hub: Arc<Hub>,
    pub sessions: Vec<watch::Receiver<SessionStatus>>,
    pub metrics: Metrics,
    pub serving: AtomicBool,
    pub identity: String,
    pub auth: Arc<LiveAuth>,
    pub orders: Arc<OrderRouter>,
    /// Per session: (session, venue, venue → gateway latency).
    pub wire_latency: Vec<(String, String, Arc<tolmach_engine::metrics::Histogram>)>,
    /// Gateway decode → WebSocket write, sampled at the first message of each burst.
    pub fanout_latency: tolmach_engine::metrics::Histogram,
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

fn unauthorized(st: &AppState, e: impl std::fmt::Display) -> Response {
    st.metrics.ws_auth_failures.fetch_add(1, Ordering::Relaxed);
    (StatusCode::UNAUTHORIZED, [(header::WWW_AUTHENTICATE, "Bearer")], e.to_string()).into_response()
}

async fn quotes(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let p = match st.auth.get().authenticate(&headers) {
        Ok(p) => p,
        Err(e) => return unauthorized(&st, e),
    };
    let mut body = Vec::from(&b"["[..]);
    let mut first = true;
    for k in st.hub.keys().into_iter().filter(|k| p.can_read(k)) {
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

async fn status(State(st): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    let auth = st.auth.get();
    if auth.mode() == AuthMode::Tokens
        && let Err(e) = auth.authenticate(&headers)
    {
        return unauthorized(&st, e);
    }
    let sessions: Vec<SessionStatus> = st.sessions.iter().map(|r| r.borrow().clone()).collect();
    Json(serde_json::json!({
        "identity": st.identity,
        "auth": {
            "generation": st.auth.generation(),
            "tokens": auth.len(),
            "in_sync": st.auth.in_sync.load(Ordering::Relaxed),
        },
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
        "# TYPE tolmach_auth_failures_total counter\ntolmach_auth_failures_total {}",
        m.ws_auth_failures.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_ws_revoked_total counter\ntolmach_ws_revoked_total {}",
        m.ws_revoked.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_auth_reloads_total counter\ntolmach_auth_reloads_total {}",
        st.auth.reloads.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_auth_reload_failures_total counter\ntolmach_auth_reload_failures_total {}",
        st.auth.reload_failures.load(Ordering::Relaxed)
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_auth_in_sync gauge\ntolmach_auth_in_sync {}",
        u8::from(st.auth.in_sync.load(Ordering::Relaxed))
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_orders_unknown_executions_total counter\ntolmach_orders_unknown_executions_total {}",
        st.orders.unknown_executions()
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_orders_in_doubt_total counter\ntolmach_orders_in_doubt_total {}",
        st.orders.in_doubt()
    );
    let _ = writeln!(
        s,
        "# TYPE tolmach_session_ready gauge\n# TYPE tolmach_session_leader gauge\n# TYPE tolmach_session_quotes_total counter"
    );
    let _ = writeln!(s, "# TYPE tolmach_wire_latency_seconds histogram");
    for (session, venue, h) in &st.wire_latency {
        h.render(&mut s, "tolmach_wire_latency_seconds", &format!("session=\"{session}\",venue=\"{venue}\""));
    }
    let _ = writeln!(s, "# TYPE tolmach_fanout_latency_seconds histogram");
    st.fanout_latency.render(&mut s, "tolmach_fanout_latency_seconds", "");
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

async fn ws_upgrade(ws: WebSocketUpgrade, headers: HeaderMap, State(st): State<Arc<AppState>>) -> Response {
    let principal = match st.auth.get().authenticate(&headers) {
        Ok(p) => p,
        Err(e) => return unauthorized(&st, e),
    };
    // Browsers that sent `bearer.<token>` also offer `tolmach.v1`; select it.
    ws.protocols([SUBPROTOCOL]).on_upgrade(move |socket| client(socket, st, principal))
}

#[derive(Deserialize)]
struct Op {
    op: String,
    #[serde(default)]
    keys: Vec<String>,
    #[serde(default)]
    id: Option<serde_json::Value>,
    // orders
    client_id: Option<String>,
    venue: Option<String>,
    symbol: Option<String>,
    side: Option<Side>,
    qty: Option<Decimal>,
    #[serde(rename = "type")]
    ord_type: Option<OrdType>,
    price: Option<Decimal>,
    tif: Option<TimeInForce>,
    account: Option<String>,
    // replica-to-replica forwarding (internal tokens only)
    on_behalf_of: Option<String>,
    req_id: Option<u64>,
    // the caller's W3C trace context, optional
    traceparent: Option<String>,
    tracestate: Option<String>,
}

/// The operations a client may send; anything else is named `unknown` in a span.
const OPS: &[&str] = &["subscribe", "unsubscribe", "list", "place", "cancel", "orders", "order_feed"];

/// The span of one client operation, a child of the caller's trace when the operation names
/// one. `ping` gets none: it carries no work and arrives every few seconds.
fn op_span(p: &Principal, op: &Op) -> tracing::Span {
    if op.op == "ping" {
        return tracing::Span::none();
    }
    let name = OPS.iter().find(|k| **k == op.op).copied().unwrap_or("unknown");
    let span = tracing::info_span!(
        "ws op",
        otel.name = %format_args!("ws {name}"),
        otel.kind = "server",
        otel.status_code = tracing::field::Empty,
        otel.status_description = tracing::field::Empty,
        op = name,
        principal = %p.name,
        on_behalf_of = op.on_behalf_of.as_deref(),
        venue = op.venue.as_deref(),
        symbol = op.symbol.as_deref(),
        client_id = op.client_id.as_deref(),
        keys = op.keys.len(),
    );
    telemetry::set_remote_parent(&span, op.traceparent.as_deref(), op.tracestate.as_deref());
    span
}

/// Marks the current operation's span as failed.
fn failed(e: &str) {
    let span = tracing::Span::current();
    span.record("otel.status_code", "error");
    span.record("otel.status_description", e);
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

fn new_order(op: &Op) -> Result<(String, NewOrder), String> {
    let need = |f: &Option<String>, name: &str| f.clone().ok_or_else(|| format!("missing {name}"));
    let client_id = need(&op.client_id, "client_id")?;
    let ord_type = op.ord_type.unwrap_or(if op.price.is_some() { OrdType::Limit } else { OrdType::Market });
    if ord_type == OrdType::Limit && op.price.is_none() {
        return Err("a limit order needs a price".into());
    }
    let qty = op.qty.ok_or("missing qty")?;
    if qty <= Decimal::ZERO {
        return Err("qty must be positive".into());
    }
    Ok((
        client_id,
        NewOrder {
            venue: VenueId::new(need(&op.venue, "venue")?),
            cl_ord_id: String::new(),
            symbol: Symbol::new(need(&op.symbol, "symbol")?),
            side: op.side.ok_or("missing side")?,
            qty,
            ord_type,
            price: op.price,
            tif: op.tif.unwrap_or(if ord_type == OrdType::Limit { TimeInForce::Gtc } else { TimeInForce::Ioc }),
            account: op.account.clone(),
        },
    ))
}

async fn handle_op(
    st: &AppState,
    p: &Principal,
    op: Op,
    streams: &mut QuoteStreams,
    feeds: &mut std::collections::HashSet<String>,
) -> Vec<Message> {
    let mut out = Vec::new();
    // Order operations act for the token's own name, or, for an internal (replica) token,
    // for the owner the forwarding replica names.
    let owner = match (&op.on_behalf_of, p.internal) {
        (Some(o), true) => o.clone(),
        (Some(_), false) => {
            failed("on_behalf_of needs an internal token");
            out.push(json(serde_json::json!({"type":"error","op":op.op,"req_id":op.req_id,"error":"on_behalf_of needs an internal token"})));
            return out;
        }
        (None, _) => p.name.clone(),
    };
    let req_id = op.req_id;
    match op.op.as_str() {
        "subscribe" => {
            let mut keys: Vec<InstrumentKey> = Vec::new();
            let mut unknown: Vec<String> = Vec::new();
            for k in &op.keys {
                if k == "*" {
                    keys.extend(st.hub.keys().into_iter().filter(|k| p.can_read(k)));
                } else {
                    match parse_key(k) {
                        Some(key) => keys.push(key),
                        None => unknown.push(k.clone()),
                    }
                }
            }
            let (mut known, mut denied) = (Vec::new(), Vec::new());
            for k in keys {
                if !p.can_read(&k) {
                    denied.push(k.to_string());
                    continue;
                }
                match st.hub.subscribe(&k) {
                    Some((latest, live)) => {
                        if let Some(u) = latest {
                            out.push(text(&u.json));
                        }
                        streams.insert(k.clone(), BroadcastStream::new(live));
                        known.push(k.to_string());
                    }
                    None => unknown.push(k.to_string()),
                }
            }
            out.push(json(
                serde_json::json!({"type":"subscribed","req_id":req_id,"keys":known,"unknown":unknown,"denied":denied}),
            ));
        }
        "unsubscribe" => {
            for k in op.keys.iter().filter_map(|k| parse_key(k)) {
                streams.remove(&k);
            }
        }
        "list" => {
            let keys: Vec<String> = st.hub.keys().iter().filter(|k| p.can_read(k)).map(|k| k.to_string()).collect();
            out.push(json(serde_json::json!({"type":"instruments","keys":keys})));
        }
        "ping" => out.push(json(serde_json::json!({
            "type":"pong","id":op.id,"time":chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
        }))),
        "place" => {
            let err = |client_id: &Option<String>, e: String| {
                failed(&e);
                json(serde_json::json!({"type":"error","op":"place","req_id":req_id,"client_id":client_id,"error":e}))
            };
            match new_order(&op) {
                Err(e) => out.push(err(&op.client_id, e)),
                Ok((_, o)) if !p.internal && !p.can_trade(o.venue.as_str()) => {
                    out.push(err(&op.client_id, format!("token {} may not trade on {}", p.name, o.venue)))
                }
                Ok((client_id, o)) => match st.orders.place(&owner, &client_id, o).await {
                    Ok(Placed::Sent { cl_ord_id }) => {
                        info!(%owner, %client_id, %cl_ord_id, via = %p.name, "order sent");
                        out.push(json(serde_json::json!({"type":"ack","op":"place","req_id":req_id,"client_id":client_id,"cl_ord_id":cl_ord_id,"duplicate":false})))
                    }
                    Ok(Placed::Duplicate { cl_ord_id, status }) => out.push(json(serde_json::json!({
                        "type":"ack","op":"place","req_id":req_id,"client_id":client_id,"cl_ord_id":cl_ord_id,"duplicate":true,"status":status
                    }))),
                    Err(e) => out.push(err(&Some(client_id), e.to_string())),
                },
            }
        }
        "cancel" => {
            let Some(client_id) = op.client_id.clone() else {
                failed("missing client_id");
                out.push(json(
                    serde_json::json!({"type":"error","op":"cancel","req_id":req_id,"error":"missing client_id"}),
                ));
                return out;
            };
            match st.orders.cancel(&owner, &client_id).await {
                Ok(id) => out.push(json(
                    serde_json::json!({"type":"ack","op":"cancel","req_id":req_id,"client_id":client_id,"cl_ord_id":id}),
                )),
                Err(e) => {
                    failed(&e.to_string());
                    out.push(json(
                        serde_json::json!({"type":"error","op":"cancel","req_id":req_id,"client_id":client_id,"error":e.to_string()}),
                    ))
                }
            }
        }
        "orders" => {
            // Its own orders; a token's `see_orders` adds others (a relayed request acts for
            // the owner it names, so only that owner's orders).
            let mut orders = Vec::new();
            if op.on_behalf_of.is_none() && p.sees_all_orders() {
                orders = st.orders.all_orders().await;
            } else {
                orders.extend(st.orders.orders_of(&owner).await);
                if op.on_behalf_of.is_none() {
                    for o in p.other_owners_seen() {
                        orders.extend(st.orders.orders_of(o).await);
                    }
                }
            }
            out.push(json(serde_json::json!({"type":"orders","orders":orders})))
        }
        "order_feed" if p.internal => {
            // A standby replica wants this replica's own order updates for one venue.
            feeds.insert(op.venue.clone().unwrap_or_else(|| "*".into()));
            out.push(json(serde_json::json!({"type":"ack","op":"order_feed","req_id":req_id})));
        }
        other => {
            failed("unknown op");
            out.push(json(serde_json::json!({"type":"error","error":format!("unknown op {other}")})))
        }
    }
    out
}

type QuoteStreams = StreamMap<InstrumentKey, BroadcastStream<Arc<tolmach_engine::QuoteUpdate>>>;

async fn client(socket: WebSocket, st: Arc<AppState>, p: Arc<Principal>) {
    st.metrics.ws_clients.fetch_add(1, Ordering::Relaxed);
    let (mut tx, mut rx) = socket.split();
    let mut streams: QuoteStreams = StreamMap::new();
    let mut feeds = std::collections::HashSet::new();
    let mut status_rx = st.hub.status();
    let mut order_rx = st.orders.subscribe();
    let mut auth_rx = st.auth.subscribe();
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
                let replies = match serde_json::from_str::<Op>(t.as_str()) {
                    Ok(op) => {
                        let span = op_span(&p, &op);
                        handle_op(&st, &p, op, &mut streams, &mut feeds).instrument(span).await
                    }
                    Err(e) => vec![json(serde_json::json!({"type":"error","error":e.to_string()}))],
                };
                for r in replies {
                    if tx.feed(r).await.is_err() { ok = false; break; }
                }
                ok &= tx.flush().await.is_ok();
            }
            Some(first) = streams.next(), if !streams.is_empty() => {
                // Write everything that is already waiting, then flush once: one syscall per
                // burst instead of one per message, and no added delay when idle.
                let mut next = Some(first);
                let mut n = 0;
                while let Some((key, item)) = next.take() {
                    let msg = match item {
                        Ok(u) => {
                            if n == 0 {
                                let d = chrono::Utc::now() - u.quote.recv_time;
                                st.fanout_latency.observe(d.num_microseconds().unwrap_or(0) as f64 / 1e6);
                            }
                            Some(text(&u.json))
                        }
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
            u = order_rx.recv() => {
                match u {
                    Ok(u) if u.owner == p.name => ok = tx.send(text(&u.json)).await.is_ok(),
                    // Another owner's update, for a client token allowed to see it.
                    Ok(u) if !p.internal && p.sees_orders_of(&u.owner) => {
                        let wrapped = format!(
                            r#"{{"type":"order_feed","owner":{},"venue":{},"update":{}}}"#,
                            serde_json::Value::String(u.owner.clone()),
                            serde_json::Value::String(u.venue.clone()),
                            String::from_utf8_lossy(&u.json)
                        );
                        ok = tx.send(Message::Text(wrapped.into())).await.is_ok();
                    }
                    Ok(u) if u.local && (feeds.contains(&u.venue) || feeds.contains("*")) => {
                        let wrapped = format!(
                            r#"{{"type":"order_feed","owner":{},"venue":{},"update":{}}}"#,
                            serde_json::Value::String(u.owner.clone()),
                            serde_json::Value::String(u.venue.clone()),
                            String::from_utf8_lossy(&u.json)
                        );
                        ok = tx.send(Message::Text(wrapped.into())).await.is_ok();
                    }
                    Ok(_) => {}
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        ok = tx.send(json(serde_json::json!({"type":"error","error":format!("missed {n} order updates; send {{\"op\":\"orders\"}}")}))).await.is_ok();
                    }
                    Err(broadcast::error::RecvError::Closed) => {}
                }
            }
            Ok(()) = auth_rx.changed() => {
                // Tokens were reloaded: keep the connection only if its token still exists
                // with exactly the same rights.
                let same = match p.key() {
                    Some(k) => st.auth.get().lookup(k).is_some_and(|now| *now == *p),
                    None => true,
                };
                if !same {
                    st.metrics.ws_revoked.fetch_add(1, Ordering::Relaxed);
                    info!(principal = %p.name, "token removed or its rights changed: closing the connection");
                    let close = axum::extract::ws::CloseFrame { code: 4001, reason: "token changed; reconnect".into() };
                    let _ = tx.send(Message::Close(Some(close))).await;
                    break;
                }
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
