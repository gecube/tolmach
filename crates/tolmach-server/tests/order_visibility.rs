//! Who sees whose orders, end to end over the WebSocket: each token its own; `see_orders`
//! adds others read-only; `*` also gets execution reports that match no order. A token
//! reload closes the connections whose rights changed and leaves the others alone.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_tungstenite::tungstenite::Message;
use tolmach_engine::{Hub, MemoryOrderStore, OrderCommand, OrderRouter, ReplicaRole, SessionStatus};
use tolmach_model::VenueId;
use tolmach_model::order::{Execution, OrderEvent, OrderStatus};
use tolmach_server::auth::{AuthConfig, AuthMode, Authenticator, LiveAuth, TokenConfig, new_token};
use tolmach_server::tls::{Ws, connect};
use tolmach_server::ws::{AppState, router};

fn token(name: &str, hash: &str, orders: &[&str], see: &[&str]) -> TokenConfig {
    TokenConfig {
        name: name.into(),
        sha256: Some(hash.into()),
        file: None,
        allow: vec![],
        orders: orders.iter().map(|s| s.to_string()).collect(),
        see_orders: see.iter().map(|s| s.to_string()).collect(),
        internal: false,
    }
}

fn cfg(tokens: Vec<TokenConfig>) -> AuthConfig {
    AuthConfig { mode: AuthMode::Tokens, tokens, ..Default::default() }
}

fn exec(id: &str, status: OrderStatus) -> Execution {
    Execution {
        venue: VenueId::new("binance"),
        cl_ord_id: id.into(),
        orig_cl_ord_id: None,
        order_id: Some("V-1".into()),
        exec_id: None,
        status,
        symbol: None,
        side: None,
        last_qty: None,
        last_px: None,
        cum_qty: Some(Decimal::ZERO),
        leaves_qty: None,
        avg_px: None,
        text: None,
        transact_time: None,
        settl_date: None,
        trade_date: None,
    }
}

async fn send(ws: &mut Ws, v: Value) {
    ws.send(Message::Text(v.to_string().into())).await.unwrap();
}

/// The next text message matching `pred`, skipping others (status frames and the like).
async fn next_where(ws: &mut Ws, what: &str, pred: impl Fn(&Value) -> bool) -> Value {
    let wait = async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(t))) => {
                    let v: Value = serde_json::from_str(t.as_str()).unwrap();
                    if pred(&v) {
                        return v;
                    }
                }
                Some(Ok(_)) => {}
                other => panic!("connection ended while waiting for {what}: {other:?}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait).await.unwrap_or_else(|_| panic!("no {what}"))
}

/// Nothing matching `pred` arrives within a short while.
async fn none_where(ws: &mut Ws, what: &str, pred: impl Fn(&Value) -> bool) {
    let wait = async {
        while let Some(Ok(m)) = ws.next().await {
            if let Message::Text(t) = m {
                let v: Value = serde_json::from_str(t.as_str()).unwrap();
                assert!(!pred(&v), "unexpected {what}: {v}");
            }
        }
    };
    let _ = tokio::time::timeout(Duration::from_millis(400), wait).await;
}

async fn next_new_order(rx: &mut mpsc::Receiver<OrderCommand>) -> String {
    loop {
        match rx.recv().await.unwrap() {
            OrderCommand::New(o) => return o.cl_ord_id,
            _ => continue,
        }
    }
}

async fn place(ws: &mut Ws, client_id: &str) -> Value {
    send(
        ws,
        json!({"op":"place","client_id":client_id,"venue":"binance","symbol":"BTC/USDT","side":"buy",
               "qty":"0.001","type":"limit","price":"30000","tif":"gtc"}),
    )
    .await;
    next_where(ws, "place answer", |v| (v["type"] == "ack" || v["type"] == "error") && v["op"] == "place").await
}

async fn orders(ws: &mut Ws) -> Vec<(String, String)> {
    send(ws, json!({"op":"orders"})).await;
    let v = next_where(ws, "orders", |v| v["type"] == "orders").await;
    let mut out: Vec<(String, String)> = v["orders"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| (o["owner"].as_str().unwrap().to_string(), o["client_id"].as_str().unwrap().to_string()))
        .collect();
    out.sort();
    out
}

fn owned(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect()
}

#[tokio::test]
async fn each_token_sees_its_own_orders_and_only_what_see_orders_grants() {
    let (dev_t, dev_h) = new_token();
    let (uat_t, uat_h) = new_token();
    let (ops_t, ops_h) = new_token();
    let (watch_t, watch_h) = new_token();
    let tokens = |watch_sees: &[&str], with_uat: bool| {
        let mut v = vec![
            token("dev", &dev_h, &["binance"], &[]),
            token("ops", &ops_h, &[], &["*"]),
            token("dev-watch", &watch_h, &[], watch_sees),
        ];
        if with_uat {
            v.push(token("uat", &uat_h, &["binance"], &[]));
        }
        cfg(v)
    };
    let auth = LiveAuth::new(Authenticator::from_config(&tokens(&["dev"], true)).unwrap());

    let orders_router = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "replica-a");
    let (cmd_tx, mut cmd_rx) = mpsc::channel(16);
    let (ev_tx, _) = broadcast::channel(16);
    let (_st_tx, st_rx) = watch::channel(SessionStatus {
        session: "bn-oe".into(),
        venue: "binance".into(),
        role: ReplicaRole::Leader,
        state: "ready".into(),
        leader: None,
        leader_address: None,
        last_error: None,
        next_in: 0,
        next_out: 0,
        ready_since: None,
        quotes: 0,
    });
    orders_router.attach("binance", cmd_tx, ev_tx.subscribe(), st_rx, None);

    let state = Arc::new(AppState {
        hub: Hub::new(64),
        sessions: vec![],
        metrics: Default::default(),
        serving: AtomicBool::new(true),
        identity: "test".into(),
        auth: auth.clone(),
        orders: orders_router,
        session_metrics: vec![],
        fanout_latency: Default::default(),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router(state)).await.unwrap() });

    let mut dev = connect(&url, Some(&dev_t), None).await.unwrap();
    let mut uat = connect(&url, Some(&uat_t), None).await.unwrap();
    let mut ops = connect(&url, Some(&ops_t), None).await.unwrap();
    let mut dw = connect(&url, Some(&watch_t), None).await.unwrap();

    // Both stands place an order with the same client id: ids are per owner.
    place(&mut dev, "c1").await;
    let dev_id = next_new_order(&mut cmd_rx).await;
    place(&mut uat, "c1").await;
    let uat_id = next_new_order(&mut cmd_rx).await;
    ev_tx.send(OrderEvent::Execution(exec(&dev_id, OrderStatus::New))).unwrap();
    ev_tx.send(OrderEvent::Execution(exec(&uat_id, OrderStatus::New))).unwrap();

    // Each stand gets its own execution, and nothing of the other's.
    let v = next_where(&mut dev, "dev's execution", |v| v["type"] == "execution").await;
    assert_eq!(v["cl_ord_id"], dev_id.as_str());
    let v = next_where(&mut uat, "uat's execution", |v| v["type"] == "execution").await;
    assert_eq!(v["cl_ord_id"], uat_id.as_str());
    none_where(&mut dev, "an update of uat's order", |v| v.to_string().contains(&uat_id)).await;
    none_where(&mut uat, "an update of dev's order", |v| v.to_string().contains(&dev_id)).await;

    // `*` sees both, wrapped with the owner; `["dev"]` sees dev's only.
    let a = next_where(&mut ops, "an order_feed", |v| v["type"] == "order_feed").await;
    let b = next_where(&mut ops, "an order_feed", |v| v["type"] == "order_feed").await;
    let mut owners = vec![a["owner"].as_str().unwrap().to_string(), b["owner"].as_str().unwrap().to_string()];
    owners.sort();
    assert_eq!(owners, ["dev", "uat"]);
    let v = next_where(&mut dw, "dev's order_feed", |v| v["type"] == "order_feed").await;
    assert_eq!((v["owner"].as_str(), v["update"]["cl_ord_id"].as_str()), (Some("dev"), Some(dev_id.as_str())));
    none_where(&mut dw, "uat's order_feed", |v| v["owner"] == "uat").await;

    // Listing follows the same rules.
    assert_eq!(orders(&mut dev).await, owned(&[("dev", "c1")]));
    assert_eq!(orders(&mut uat).await, owned(&[("uat", "c1")]));
    assert_eq!(orders(&mut ops).await, owned(&[("dev", "c1"), ("uat", "c1")]));
    assert_eq!(orders(&mut dw).await, owned(&[("dev", "c1")]));

    // Seeing is not acting: a watcher cannot cancel or trade.
    send(&mut ops, json!({"op":"cancel","client_id":"c1"})).await;
    let v = next_where(&mut ops, "cancel refused", |v| v["type"] == "error" && v["op"] == "cancel").await;
    assert!(v["error"].as_str().unwrap().contains("unknown order"), "{v}");
    let v = place(&mut ops, "x1").await;
    assert_eq!(v["type"], "error", "{v}");

    // A report for an order nobody here placed: only `*` hears of it.
    ev_tx.send(OrderEvent::Execution(exec("placed-before-us", OrderStatus::Filled))).unwrap();
    let v = next_where(&mut ops, "the unknown execution", |v| v["update"]["type"] == "unknown_execution").await;
    assert_eq!((v["owner"].as_str(), v["update"]["cl_ord_id"].as_str()), (Some(""), Some("placed-before-us")));
    none_where(&mut dw, "the unknown execution", |v| v.to_string().contains("placed-before-us")).await;
    none_where(&mut dev, "the unknown execution", |v| v.to_string().contains("placed-before-us")).await;

    // Reload: uat is removed and the watcher's rights change; dev and ops are untouched.
    auth.replace(Authenticator::from_config(&tokens(&["dev", "uat"], false)).unwrap());
    for (name, ws) in [("uat", &mut uat), ("dev-watch", &mut dw)] {
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match ws.next().await {
                    Some(Ok(Message::Close(Some(f)))) => return u16::from(f.code),
                    Some(Ok(_)) => continue,
                    other => panic!("{name}: no close frame: {other:?}"),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(closed, 4001, "{name}");
    }
    for ws in [&mut dev, &mut ops] {
        send(ws, json!({"op":"ping","id":1})).await;
        next_where(ws, "pong", |v| v["type"] == "pong").await;
    }
    // A removed token is refused from then on.
    assert!(connect(&url, Some(&uat_t), None).await.is_err());
}
