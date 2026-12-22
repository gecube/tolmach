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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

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
    /// WebSocket connections per token name. Few tokens, and touched only on connect and
    /// disconnect, so a lock is fine.
    pub clients: Mutex<BTreeMap<String, ClientCounts>>,
}

/// One token's WebSocket connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClientCounts {
    /// Open now.
    pub open: i64,
    pub connects: u64,
    pub disconnects: u64,
}

impl Metrics {
    fn client_connected(&self, token: &str) {
        self.ws_clients.fetch_add(1, Ordering::Relaxed);
        let mut c = self.clients.lock().unwrap();
        let e = c.entry(token.to_string()).or_default();
        e.open += 1;
        e.connects += 1;
    }

    fn client_disconnected(&self, token: &str) {
        self.ws_clients.fetch_sub(1, Ordering::Relaxed);
        let mut c = self.clients.lock().unwrap();
        let e = c.entry(token.to_string()).or_default();
        e.open -= 1;
        e.disconnects += 1;
    }
}

/// What `/metrics` reports for one configured session besides its status.
pub struct SessionMetrics {
    pub session: String,
    pub venue: String,
    /// Venue → gateway latency of quotes.
    pub wire_latency: Arc<tolmach_engine::metrics::Histogram>,
    pub counters: Arc<tolmach_engine::metrics::SessionCounters>,
    /// When the venue holds the session open: `tolmach_session_scheduled`.
    pub schedule: tolmach_session::Schedule,
}

pub struct AppState {
    pub hub: Arc<Hub>,
    pub sessions: Vec<watch::Receiver<SessionStatus>>,
    pub metrics: Metrics,
    pub serving: AtomicBool,
    pub identity: String,
    pub auth: Arc<LiveAuth>,
    pub orders: Arc<OrderRouter>,
    /// Per configured session, in the order of `sessions`.
    pub session_metrics: Vec<SessionMetrics>,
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

/// A label value, escaped for the Prometheus text format.
fn esc(v: &str) -> String {
    v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// Writes one metric family: HELP and TYPE, then every sample (`a="b",c="d"`, value), so the
/// samples of a family stay together as the text format requires.
fn family<V: std::fmt::Display>(
    out: &mut String,
    name: &str,
    kind: &str,
    help: &str,
    samples: impl IntoIterator<Item = (String, V)>,
) {
    use std::fmt::Write;
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for (labels, v) in samples {
        if labels.is_empty() {
            let _ = writeln!(out, "{name} {v}");
        } else {
            let _ = writeln!(out, "{name}{{{labels}}} {v}");
        }
    }
}

fn one<V: std::fmt::Display>(v: V) -> [(String, V); 1] {
    [(String::new(), v)]
}

pub(crate) fn render_metrics(st: &AppState, now: chrono::DateTime<chrono::Utc>) -> String {
    use std::fmt::Write;
    let mut s = String::new();
    let m = &st.metrics;
    let load = |a: &AtomicU64| a.load(Ordering::Relaxed);
    family(
        &mut s,
        "tolmach_build_info",
        "gauge",
        "The running tolmach version.",
        [(format!("version=\"{}\"", env!("CARGO_PKG_VERSION")), 1)],
    );
    family(
        &mut s,
        "tolmach_quotes_published_total",
        "counter",
        "Quotes published to the hub.",
        one(st.hub.published_total()),
    );
    family(
        &mut s,
        "tolmach_ws_clients",
        "gauge",
        "WebSocket connections open now.",
        one(m.ws_clients.load(Ordering::Relaxed)),
    );
    family(
        &mut s,
        "tolmach_ws_messages_total",
        "counter",
        "Quote messages written to WebSocket clients.",
        one(load(&m.ws_messages)),
    );
    family(
        &mut s,
        "tolmach_ws_conflated_total",
        "counter",
        "Quotes a slow client skipped (it got the newest instead).",
        one(load(&m.ws_conflated)),
    );
    family(
        &mut s,
        "tolmach_auth_failures_total",
        "counter",
        "Requests refused for a missing or unknown token.",
        one(load(&m.ws_auth_failures)),
    );
    family(
        &mut s,
        "tolmach_ws_revoked_total",
        "counter",
        "Connections closed because their token was removed or its rights changed.",
        one(load(&m.ws_revoked)),
    );
    family(
        &mut s,
        "tolmach_auth_reloads_total",
        "counter",
        "Token changes applied without a restart.",
        one(load(&st.auth.reloads)),
    );
    family(
        &mut s,
        "tolmach_auth_reload_failures_total",
        "counter",
        "Token changes refused (the previous tokens stay).",
        one(load(&st.auth.reload_failures)),
    );
    family(
        &mut s,
        "tolmach_auth_in_sync",
        "gauge",
        "1 when the tokens in force are the ones on disk.",
        one(u8::from(st.auth.in_sync.load(Ordering::Relaxed))),
    );
    family(
        &mut s,
        "tolmach_orders_unknown_executions_total",
        "counter",
        "Execution reports for orders this gateway does not know.",
        one(st.orders.unknown_executions()),
    );
    family(
        &mut s,
        "tolmach_orders_in_doubt_total",
        "counter",
        "Orders or cancels the venue did not answer in time.",
        one(st.orders.in_doubt()),
    );

    // Per WebSocket client, by token name.
    let clients: Vec<(String, ClientCounts)> =
        m.clients.lock().unwrap().iter().map(|(k, v)| (format!("token=\"{}\"", esc(k)), *v)).collect();
    family(
        &mut s,
        "tolmach_ws_client_connections",
        "gauge",
        "WebSocket connections open now, per token.",
        clients.iter().map(|(l, c)| (l.clone(), c.open)),
    );
    family(
        &mut s,
        "tolmach_ws_client_connects_total",
        "counter",
        "WebSocket connections opened, per token.",
        clients.iter().map(|(l, c)| (l.clone(), c.connects)),
    );
    family(
        &mut s,
        "tolmach_ws_client_disconnects_total",
        "counter",
        "WebSocket connections closed, per token.",
        clients.iter().map(|(l, c)| (l.clone(), c.disconnects)),
    );

    // Per venue session.
    let statuses: Vec<SessionStatus> = st.sessions.iter().map(|r| r.borrow().clone()).collect();
    let sl = |session: &str, venue: &str| format!("session=\"{}\",venue=\"{}\"", esc(session), esc(venue));
    family(
        &mut s,
        "tolmach_session_ready",
        "gauge",
        "1 while this replica's session is logged on and ready.",
        statuses.iter().map(|x| (sl(&x.session, &x.venue), u8::from(x.state == "ready"))),
    );
    family(
        &mut s,
        "tolmach_session_leader",
        "gauge",
        "1 while this replica holds the session's lease.",
        statuses.iter().map(|x| (sl(&x.session, &x.venue), u8::from(x.role == tolmach_engine::ReplicaRole::Leader))),
    );
    family(
        &mut s,
        "tolmach_session_quotes_total",
        "counter",
        "Quotes this replica's session decoded.",
        statuses.iter().map(|x| (sl(&x.session, &x.venue), x.quotes)),
    );
    let sm = &st.session_metrics;
    family(
        &mut s,
        "tolmach_session_scheduled",
        "gauge",
        "1 while the venue's schedule holds the session open (0 in a daily break or the weekend).",
        sm.iter().map(|x| (sl(&x.session, &x.venue), u8::from(x.schedule.is_open(now)))),
    );
    let counter =
        |s: &mut String, name: &str, help: &str, f: fn(&tolmach_engine::metrics::SessionCounters) -> &AtomicU64| {
            family(s, name, "counter", help, sm.iter().map(|x| (sl(&x.session, &x.venue), load(f(&x.counters)))));
        };
    counter(&mut s, "tolmach_session_logons_total", "Logons the venue accepted.", |c| &c.logons);
    counter(&mut s, "tolmach_session_logon_rejects_total", "Logons the venue refused.", |c| &c.logon_rejects);
    counter(
        &mut s,
        "tolmach_session_seq_too_low_total",
        "Venue messages with a MsgSeqNum below the one expected.",
        |c| &c.seq_too_low,
    );
    counter(&mut s, "tolmach_session_rejects_total", "Session-level Rejects (35=3) from the venue.", |c| &c.rejects);
    counter(&mut s, "tolmach_session_gaps_total", "Inbound sequence gaps.", |c| &c.gaps);
    counter(
        &mut s,
        "tolmach_session_seq_resets_total",
        "Sequence numbers restarted at 1 because the schedule began a new FIX session.",
        |c| &c.seq_resets,
    );
    counter(&mut s, "tolmach_subscription_rejects_total", "Market data subscriptions the venue rejected.", |c| {
        &c.subscription_rejects
    });
    family(
        &mut s,
        "tolmach_session_disconnects_total",
        "counter",
        "Connections to the venue that ended, by reason: connect, connection, schedule, logout, logon_rejected, timeout, protocol, lease, shutdown.",
        sm.iter().flat_map(|x| {
            let l = sl(&x.session, &x.venue);
            x.counters.disconnects().map(move |(r, n)| (format!("{l},reason=\"{r}\""), n))
        }),
    );

    // Per instrument, as this replica's clients see it (a standby's come over the relay).
    let instruments = st.hub.instrument_stats();
    let il = |k: &InstrumentKey| format!("venue=\"{}\",symbol=\"{}\"", esc(k.venue.as_str()), esc(k.symbol.as_str()));
    family(
        &mut s,
        "tolmach_instrument_quotes_total",
        "counter",
        "Quotes published per instrument.",
        instruments.iter().map(|i| (il(&i.key), i.quotes)),
    );
    family(
        &mut s,
        "tolmach_instrument_last_quote_timestamp_seconds",
        "gauge",
        "When the instrument's latest quote was received (absent before the first).",
        instruments.iter().filter_map(|i| i.last_recv.map(|t| (il(&i.key), t.timestamp_micros() as f64 / 1e6))),
    );

    let _ = writeln!(s, "# HELP tolmach_wire_latency_seconds Venue time to decode time of quotes.");
    let _ = writeln!(s, "# TYPE tolmach_wire_latency_seconds histogram");
    for x in sm {
        x.wire_latency.render(&mut s, "tolmach_wire_latency_seconds", &sl(&x.session, &x.venue));
    }
    let _ =
        writeln!(s, "# HELP tolmach_fanout_latency_seconds Decode time to WebSocket write, first message of a burst.");
    let _ = writeln!(s, "# TYPE tolmach_fanout_latency_seconds histogram");
    st.fanout_latency.render(&mut s, "tolmach_fanout_latency_seconds", "");
    s
}

async fn metrics(State(st): State<Arc<AppState>>) -> Response {
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], render_metrics(&st, chrono::Utc::now())).into_response()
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
    st.metrics.client_connected(&p.name);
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
    st.metrics.client_disconnected(&p.name);
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use tolmach_engine::metrics::{Histogram, SessionCounters};
    use tolmach_model::md::{Level, Quote};

    fn state() -> Arc<AppState> {
        let status = SessionStatus {
            session: "integral-md".into(),
            venue: "integral".into(),
            role: tolmach_engine::ReplicaRole::Leader,
            state: "ready".into(),
            leader: None,
            leader_address: None,
            last_error: None,
            next_in: 0,
            next_out: 0,
            ready_since: None,
            quotes: 3,
        };
        let counters = Arc::new(SessionCounters::default());
        counters.logons.fetch_add(2, Ordering::Relaxed);
        counters.seq_resets.fetch_add(1, Ordering::Relaxed);
        counters.disconnected("schedule");
        let hub = Hub::new(16);
        hub.declare(InstrumentKey::new("integral", "USD/JPY"));
        Arc::new(AppState {
            hub,
            sessions: vec![watch::channel(status).1],
            metrics: Default::default(),
            serving: true.into(),
            identity: "test".into(),
            auth: crate::auth::LiveAuth::load(&Default::default()).unwrap(),
            orders: OrderRouter::new(Arc::new(tolmach_engine::MemoryOrderStore::new()), "test"),
            session_metrics: vec![SessionMetrics {
                session: "integral-md".into(),
                venue: "integral".into(),
                wire_latency: Arc::new(Histogram::default()),
                counters,
                schedule: tolmach_session::Schedule::fx_week(),
            }],
            fanout_latency: Default::default(),
        })
    }

    fn sample<'a>(text: &'a str, series: &str) -> Option<&'a str> {
        text.lines().find_map(|l| l.strip_prefix(series)?.strip_prefix(' '))
    }

    #[test]
    fn session_instrument_and_client_metrics() {
        let st = state();
        let recv = Utc.with_ymd_and_hms(2026, 12, 21, 22, 0, 13).unwrap();
        st.hub.publish(Quote {
            key: InstrumentKey::new("integral", "EUR/USD"),
            bid: Some(Level::new(Decimal::new(117, 2), None)),
            ask: None,
            bids: vec![],
            asks: vec![],
            tradable: true,
            venue_time: None,
            recv_time: recv,
        });
        st.metrics.client_connected("shilan-dev");
        st.metrics.client_connected("shilan-dev");
        st.metrics.client_disconnected("shilan-dev");

        let monday = Utc.with_ymd_and_hms(2026, 12, 21, 12, 0, 0).unwrap();
        let m = render_metrics(&st, monday);
        let l = r#"{session="integral-md",venue="integral"}"#;
        assert_eq!(sample(&m, &format!("tolmach_build_info{{version=\"{}\"}}", env!("CARGO_PKG_VERSION"))), Some("1"));
        assert_eq!(sample(&m, &format!("tolmach_session_scheduled{l}")), Some("1"));
        assert_eq!(sample(&m, &format!("tolmach_session_ready{l}")), Some("1"));
        assert_eq!(sample(&m, &format!("tolmach_session_logons_total{l}")), Some("2"));
        assert_eq!(sample(&m, &format!("tolmach_session_seq_resets_total{l}")), Some("1"));
        assert_eq!(sample(&m, &format!("tolmach_session_seq_too_low_total{l}")), Some("0"));
        assert_eq!(
            sample(
                &m,
                r#"tolmach_session_disconnects_total{session="integral-md",venue="integral",reason="schedule"}"#
            ),
            Some("1")
        );
        assert_eq!(
            sample(&m, r#"tolmach_session_disconnects_total{session="integral-md",venue="integral",reason="logout"}"#),
            Some("0")
        );
        assert_eq!(sample(&m, r#"tolmach_instrument_quotes_total{venue="integral",symbol="EUR/USD"}"#), Some("1"));
        assert_eq!(sample(&m, r#"tolmach_instrument_quotes_total{venue="integral",symbol="USD/JPY"}"#), Some("0"));
        assert_eq!(
            sample(&m, r#"tolmach_instrument_last_quote_timestamp_seconds{venue="integral",symbol="EUR/USD"}"#),
            Some(recv.timestamp().to_string().as_str())
        );
        assert!(!m.contains(r#"tolmach_instrument_last_quote_timestamp_seconds{venue="integral",symbol="USD/JPY"}"#));
        assert_eq!(sample(&m, r#"tolmach_ws_client_connections{token="shilan-dev"}"#), Some("1"));
        assert_eq!(sample(&m, r#"tolmach_ws_client_connects_total{token="shilan-dev"}"#), Some("2"));
        assert_eq!(sample(&m, r#"tolmach_ws_client_disconnects_total{token="shilan-dev"}"#), Some("1"));
        assert_eq!(sample(&m, "tolmach_ws_clients"), Some("1"));

        // Saturday: the FX week is closed, whatever the session is doing.
        let saturday = Utc.with_ymd_and_hms(2026, 12, 19, 12, 0, 0).unwrap();
        assert_eq!(sample(&render_metrics(&st, saturday), &format!("tolmach_session_scheduled{l}")), Some("0"));
    }

    #[test]
    fn every_family_is_declared_once_and_kept_together() {
        let m = render_metrics(&state(), Utc::now());
        let mut seen = std::collections::HashSet::new();
        let mut current = String::new();
        for line in m.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let name = rest.split(' ').next().unwrap().to_string();
                assert!(seen.insert(name.clone()), "{name} declared twice");
                current = name;
                continue;
            }
            if line.starts_with('#') {
                continue;
            }
            let series = line.split(['{', ' ']).next().unwrap();
            let base = ["_bucket", "_sum", "_count"]
                .iter()
                .find_map(|s| series.strip_suffix(s).filter(|b| *b == current))
                .unwrap_or(series);
            assert_eq!(base, current, "{line} sits under {current}");
        }
    }

    #[test]
    fn label_values_are_escaped() {
        assert_eq!(esc(r#"a"b\c"#), r#"a\"b\\c"#);
        assert_eq!(esc("a\nb"), r"a\nb");
    }
}
