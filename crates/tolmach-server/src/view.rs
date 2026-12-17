//! `tolmach view`: a read-only web client of a running gateway.
//!
//! It subscribes to the gateway with its own token, keeps the latest quote per instrument and
//! the latest status per feed, and serves the gateway's live page to browsers. Browsers get
//! the page and the stream, never the token, and can send nothing upstream: the view forwards
//! no operation, so it cannot place or cancel an order whatever its token allows.
//!
//! The upstream connection shows on the page as one more feed, `upstream`, live or down. While
//! it is down the page keeps the last quotes; on reconnect the gateway's snapshot replaces them.

use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::Result;
use axum::Router;
use axum::extract::State;
use axum::extract::ws::{Message as BrowserMsg, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::response::{Html, Response};
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message as UpstreamMsg;
use tracing::{info, warn};

use crate::tls::{self, ClientTls};

/// The session name the upstream connection carries on the page.
pub const UPSTREAM_FEED: &str = "upstream";

const FIRST_RETRY: Duration = Duration::from_millis(500);
const MAX_RETRY: Duration = Duration::from_secs(30);
/// Updates a slow browser may fall behind by before it gets a fresh snapshot instead.
const BROWSER_BACKLOG: usize = 1024;

/// Where and how the view subscribes.
pub struct ViewOptions {
    /// The gateway's WebSocket, `ws://…/ws` or `wss://…/ws`.
    pub upstream: String,
    /// Bearer token, when the gateway uses tokens.
    pub token: Option<String>,
    /// TLS for a `wss://` gateway; the public web roots when `None`.
    pub tls: Option<ClientTls>,
    /// Instrument keys (`venue:SYMBOL`) to subscribe to; `*` is everything the token may read.
    pub keys: Vec<String>,
}

#[derive(Default)]
struct Book {
    /// The latest quote message per `venue:symbol`, as the gateway sent it.
    quotes: BTreeMap<String, Utf8Bytes>,
    /// The latest status message per feed, `upstream` included.
    feeds: BTreeMap<String, Utf8Bytes>,
}

/// What the view knows, shared by the upstream task and the browser connections.
pub struct ViewState {
    book: RwLock<Book>,
    tx: broadcast::Sender<Utf8Bytes>,
}

impl Default for ViewState {
    fn default() -> Self {
        let state = Self { book: RwLock::default(), tx: broadcast::channel(BROWSER_BACKLOG).0 };
        state.set_upstream(false);
        state
    }
}

impl ViewState {
    /// The messages a browser gets first: every feed's status, then every instrument's quote.
    pub fn snapshot(&self) -> Vec<Utf8Bytes> {
        let book = self.book.read().unwrap();
        book.feeds.values().chain(book.quotes.values()).cloned().collect()
    }

    /// Whether the upstream connection is live.
    pub fn upstream_live(&self) -> bool {
        self.book.read().unwrap().feeds.get(UPSTREAM_FEED).is_some_and(|m| m.as_str().contains(r#""state":"live""#))
    }

    fn set_upstream(&self, live: bool) {
        let msg = serde_json::json!({"type":"status","feed":{
            "session": UPSTREAM_FEED, "venue": "view", "state": if live { "live" } else { "down" }, "role": "client"}});
        self.publish(Kind::Feed(UPSTREAM_FEED.to_string()), msg.to_string().into());
    }

    /// Takes one message from the gateway: quotes and feed statuses are kept and passed on,
    /// anything else is dropped.
    fn apply(&self, text: &str) {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(text) else { return };
        let s = |k: &str| v[k].as_str().unwrap_or_default();
        let kind = match s("type") {
            "quote" => Kind::Quote(format!("{}:{}", s("venue"), s("symbol"))),
            "status" => match v["feed"]["session"].as_str() {
                Some(session) if session != UPSTREAM_FEED => Kind::Feed(session.to_string()),
                _ => return,
            },
            "subscribed" => {
                let none = |k: &str| v[k].as_array().is_none_or(|a| a.is_empty());
                if !none("unknown") || !none("denied") {
                    warn!(unknown = %v["unknown"], denied = %v["denied"], "the gateway refused some keys");
                }
                return;
            }
            "error" => {
                warn!(message = text, "the gateway answered with an error");
                return;
            }
            _ => return,
        };
        self.publish(kind, text.into());
    }

    fn publish(&self, kind: Kind, msg: Utf8Bytes) {
        {
            let mut book = self.book.write().unwrap();
            match kind {
                Kind::Quote(k) => book.quotes.insert(k, msg.clone()),
                Kind::Feed(k) => book.feeds.insert(k, msg.clone()),
            };
        }
        // No browser connected is not an error.
        let _ = self.tx.send(msg);
    }
}

enum Kind {
    Quote(String),
    Feed(String),
}

/// The browser side: the live page, its WebSocket, and probes.
pub fn router(state: Arc<ViewState>) -> Router {
    Router::new()
        .route("/", get(|| async { Html(include_str!("index.html")) }))
        .route("/ws", get(browser_upgrade))
        .route("/healthz", get(|| async { "ok" }))
        .route("/readyz", get(|| async { "ready" }))
        .with_state(state)
}

async fn browser_upgrade(ws: WebSocketUpgrade, State(st): State<Arc<ViewState>>) -> Response {
    ws.on_upgrade(move |socket| browser(socket, st))
}

/// One browser: the snapshot, then every update. What the browser sends is read only to
/// notice that it left; the page's `subscribe` needs no answer, it already gets everything.
async fn browser(mut socket: WebSocket, st: Arc<ViewState>) {
    // Subscribe before the snapshot, so nothing between the two is lost; a repeat is harmless.
    let mut rx = st.tx.subscribe();
    if send_all(&mut socket, st.snapshot()).await.is_err() {
        return;
    }
    loop {
        tokio::select! {
            m = rx.recv() => match m {
                Ok(msg) => if socket.send(BrowserMsg::Text(msg)).await.is_err() { return },
                // Too slow: skip to the latest of everything rather than slow anyone down.
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    if send_all(&mut socket, st.snapshot()).await.is_err() { return }
                }
                Err(broadcast::error::RecvError::Closed) => return,
            },
            m = socket.recv() => match m {
                None | Some(Err(_)) | Some(Ok(BrowserMsg::Close(_))) => return,
                Some(Ok(_)) => {}
            },
        }
    }
}

async fn send_all(socket: &mut WebSocket, msgs: Vec<Utf8Bytes>) -> Result<(), axum::Error> {
    for m in msgs {
        socket.feed(BrowserMsg::Text(m)).await?;
    }
    socket.flush().await
}

/// Follows the gateway forever: connect, subscribe, keep every quote and status; on any
/// failure mark `upstream` down and reconnect with backoff (0.5 s doubling to 30 s).
pub async fn follow(st: Arc<ViewState>, opts: ViewOptions) {
    let mut retry = FIRST_RETRY;
    loop {
        match follow_once(&st, &opts, &mut retry).await {
            Ok(()) => warn!(upstream = %opts.upstream, "the gateway closed the connection"),
            Err(e) => warn!(upstream = %opts.upstream, error = %format!("{e:#}"), "upstream connection failed"),
        }
        st.set_upstream(false);
        tokio::time::sleep(retry).await;
        retry = (retry * 2).min(MAX_RETRY);
    }
}

async fn follow_once(st: &ViewState, opts: &ViewOptions, retry: &mut Duration) -> Result<()> {
    let mut ws = tls::connect(&opts.upstream, opts.token.as_deref(), opts.tls.as_ref()).await?;
    let keys = if opts.keys.is_empty() { vec!["*".to_string()] } else { opts.keys.clone() };
    ws.send(UpstreamMsg::Text(serde_json::json!({"op":"subscribe","keys":keys}).to_string().into())).await?;
    info!(upstream = %opts.upstream, "following the gateway");
    st.set_upstream(true);
    *retry = FIRST_RETRY;
    while let Some(m) = ws.next().await {
        match m? {
            UpstreamMsg::Text(t) => st.apply(t.as_str()),
            UpstreamMsg::Close(_) => break,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap;
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;

    const QUOTE_1: &str = r#"{"type":"quote","venue":"binance","symbol":"BTC/USDT","bid":"1","ask":"2"}"#;
    const QUOTE_2: &str = r#"{"type":"quote","venue":"binance","symbol":"BTC/USDT","bid":"3","ask":"4"}"#;
    const FEED: &str =
        r#"{"type":"status","feed":{"session":"binance-md","venue":"binance","state":"live","role":"leader"}}"#;

    /// A gateway stand-in: checks the token, records the client's subscribe, then sends what
    /// the test pushes into `script` and closes when the test sends `None`.
    async fn gateway() -> (String, mpsc::UnboundedSender<Option<&'static str>>, mpsc::UnboundedReceiver<String>) {
        let (script_tx, script_rx) = mpsc::unbounded_channel::<Option<&'static str>>();
        let (seen_tx, seen_rx) = mpsc::unbounded_channel::<String>();
        let script = Arc::new(tokio::sync::Mutex::new(script_rx));
        let app = Router::new().route(
            "/ws",
            get(move |ws: WebSocketUpgrade, headers: HeaderMap| {
                let script = script.clone();
                let seen = seen_tx.clone();
                async move {
                    assert_eq!(headers["authorization"], "Bearer tok", "the view sends its token");
                    ws.on_upgrade(move |mut socket| async move {
                        if let Some(Ok(BrowserMsg::Text(t))) = socket.recv().await {
                            let _ = seen.send(t.to_string());
                        }
                        let mut script = script.lock().await;
                        while let Some(Some(msg)) = script.recv().await {
                            if socket.send(BrowserMsg::Text(msg.into())).await.is_err() {
                                return;
                            }
                        }
                    })
                }
            }),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("ws://{addr}/ws"), script_tx, seen_rx)
    }

    async fn next_text(ws: &mut tls::Ws) -> serde_json::Value {
        loop {
            let m = tokio::time::timeout(Duration::from_secs(5), ws.next()).await.expect("a message in time");
            if let Some(Ok(UpstreamMsg::Text(t))) = m {
                return serde_json::from_str(t.as_str()).unwrap();
            }
        }
    }

    async fn wait_for(what: &str, cond: impl Fn() -> bool) {
        for _ in 0..200 {
            if cond() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        panic!("timed out waiting for {what}");
    }

    #[tokio::test]
    async fn a_browser_gets_the_snapshot_then_updates_and_sees_the_upstream_drop() {
        let (upstream, script, mut seen) = gateway().await;
        let st = Arc::new(ViewState::default());
        let opts = ViewOptions { upstream, token: Some("tok".into()), tls: None, keys: vec![] };
        tokio::spawn(follow(st.clone(), opts));

        // The view subscribes to everything its token may read.
        let sub: serde_json::Value = serde_json::from_str(&seen.recv().await.unwrap()).unwrap();
        assert_eq!(sub, serde_json::json!({"op":"subscribe","keys":["*"]}));
        script.send(Some(FEED)).unwrap();
        script.send(Some(QUOTE_1)).unwrap();
        wait_for("the first quote", || st.snapshot().len() == 3).await;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, router(st)).await.unwrap() });
        let mut browser = tls::connect(&format!("ws://{addr}/ws"), None, None).await.unwrap();

        // Snapshot: feeds (by session name), then quotes.
        let m = next_text(&mut browser).await;
        assert_eq!(m["feed"]["session"], "binance-md");
        let m = next_text(&mut browser).await;
        assert_eq!((m["feed"]["session"].as_str(), m["feed"]["state"].as_str()), (Some(UPSTREAM_FEED), Some("live")));
        let m = next_text(&mut browser).await;
        assert_eq!(m["bid"], "1");

        // An update, as it comes.
        script.send(Some(QUOTE_2)).unwrap();
        assert_eq!(next_text(&mut browser).await["bid"], "3");

        // The gateway goes away: the page is told, and the view comes back by itself.
        script.send(None).unwrap();
        let m = next_text(&mut browser).await;
        assert_eq!((m["feed"]["session"].as_str(), m["feed"]["state"].as_str()), (Some(UPSTREAM_FEED), Some("down")));
        let _ = seen.recv().await.expect("a second subscribe after the reconnect");
        let m = next_text(&mut browser).await;
        assert_eq!((m["feed"]["session"].as_str(), m["feed"]["state"].as_str()), (Some(UPSTREAM_FEED), Some("live")));
    }

    #[test]
    fn only_quotes_and_feed_statuses_are_kept() {
        let st = ViewState::default();
        assert!(!st.upstream_live());
        st.apply(r#"{"type":"subscribed","keys":[],"unknown":["x:Y"],"denied":[]}"#);
        st.apply(r#"{"type":"pong","id":1}"#);
        st.apply("not json");
        // A gateway cannot overwrite the view's own upstream marker.
        st.apply(r#"{"type":"status","feed":{"session":"upstream","state":"live"}}"#);
        assert!(!st.upstream_live());
        assert_eq!(st.snapshot().len(), 1);
        st.apply(QUOTE_1);
        st.apply(QUOTE_2);
        st.apply(FEED);
        let snap: Vec<serde_json::Value> =
            st.snapshot().iter().map(|m| serde_json::from_str(m.as_str()).unwrap()).collect();
        assert_eq!(snap.len(), 3, "one status per feed, one quote per instrument: {snap:?}");
        assert_eq!(snap[2]["bid"], "3", "the latest quote wins");
    }
}
