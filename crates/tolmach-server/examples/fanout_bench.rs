//! Fan-out benchmark: one publisher, many WebSocket clients, real sockets.
//!
//! cargo run --release -p tolmach-server --example fanout_bench -- [clients] [instruments] [quotes_per_sec] [seconds]

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use rust_decimal::Decimal;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tolmach_engine::Hub;
use tolmach_model::InstrumentKey;
use tolmach_model::md::{Level, Quote};
use tolmach_server::ws::{AppState, router};

#[tokio::main]
async fn main() {
    let args: Vec<u64> = std::env::args().skip(1).filter_map(|a| a.parse().ok()).collect();
    let clients = *args.first().unwrap_or(&1000) as usize;
    let instruments = *args.get(1).unwrap_or(&20) as usize;
    let rate = *args.get(2).unwrap_or(&2000);
    let seconds = *args.get(3).unwrap_or(&10);

    let hub = Hub::new(256);
    let keys: Vec<InstrumentKey> =
        (0..instruments).map(|i| InstrumentKey::new("bench", format!("SYM{i}/USD"))).collect();
    for k in &keys {
        hub.declare(k.clone());
    }
    let state = Arc::new(AppState {
        hub: hub.clone(),
        sessions: vec![],
        metrics: Default::default(),
        serving: true.into(),
        identity: "bench".into(),
        auth: tolmach_server::auth::Authenticator::from_config(&Default::default()).unwrap(),
        wire_latency: vec![],
        fanout_latency: Default::default(),
        orders: tolmach_engine::OrderRouter::new(Arc::new(tolmach_engine::MemoryOrderStore::new()), "bench"),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(axum::serve(listener, router(state.clone())).into_future());

    let (stop_tx, stop_rx) = watch::channel(false);
    let mut joins = Vec::new();
    for _ in 0..clients {
        let mut stop = stop_rx.clone();
        let url = format!("ws://{addr}/ws");
        joins.push(tokio::spawn(async move {
            // Many simultaneous connects can overflow the accept backlog: retry.
            let mut attempt = 0;
            let (mut ws, _) = loop {
                match tokio_tungstenite::connect_async(&url).await {
                    Ok(c) => break c,
                    Err(e) if attempt < 50 => {
                        attempt += 1;
                        let _ = e;
                        tokio::time::sleep(Duration::from_millis(20 * attempt)).await;
                    }
                    Err(e) => panic!("connect: {e}"),
                }
            };
            ws.send(Message::Text(r#"{"op":"subscribe","keys":["*"]}"#.into())).await.unwrap();
            let mut lat_us: Vec<i64> = Vec::with_capacity(1 << 16);
            loop {
                tokio::select! {
                    m = ws.next() => {
                        let Some(Ok(Message::Text(t))) = m else { break };
                        let now = Utc::now();
                        // Cheap extraction: the benchmark measures the server, not JSON parsing.
                        if let Some(i) = t.as_str().find("\"recv_time\":\"") {
                            let rest = &t.as_str()[i + 13..];
                            if let Some(rt) = rest.split('"').next().and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok()) {
                                lat_us.push((now - rt.with_timezone(&Utc)).num_microseconds().unwrap_or(0));
                            }
                        }
                    }
                    _ = stop.changed() => break,
                }
            }
            lat_us
        }));
    }
    // Let every client subscribe.
    let t0 = std::time::Instant::now();
    while hub.subscribers() < clients * instruments {
        assert!(
            t0.elapsed() < Duration::from_secs(60),
            "only {} of {} subscriptions after 60 s",
            hub.subscribers(),
            clients * instruments
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    println!("{clients} clients × {instruments} instruments subscribed; publishing {rate}/s for {seconds}s");
    let period = Duration::from_secs_f64(1.0 / rate as f64);
    let mut tick = tokio::time::interval(period);
    let total = rate * seconds;
    for i in 0..total {
        tick.tick().await;
        let k = &keys[(i as usize) % instruments];
        hub.publish(Quote {
            key: k.clone(),
            bid: Some(Level::new(Decimal::new(106_700 + (i % 100) as i64, 5), Some(Decimal::ONE))),
            ask: Some(Level::new(Decimal::new(106_800, 5), Some(Decimal::ONE))),
            bids: vec![],
            asks: vec![],
            tradable: true,
            venue_time: None,
            recv_time: Utc::now(),
        });
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _ = stop_tx.send(true);
    let mut all: Vec<i64> = Vec::new();
    for j in joins {
        all.extend(j.await.unwrap());
    }
    all.sort_unstable();
    let p = |q: f64| all[((all.len() - 1) as f64 * q) as usize] as f64 / 1000.0;
    let delivered = all.len() as u64;
    let expected = total * clients as u64;
    println!(
        "delivered {delivered} of {expected} pushes ({:.1}%), conflated {}",
        100.0 * delivered as f64 / expected as f64,
        state.metrics.ws_conflated.load(std::sync::atomic::Ordering::Relaxed)
    );
    println!(
        "publish → client latency: p50={:.3} ms p90={:.3} ms p99={:.3} ms p99.9={:.3} ms max={:.3} ms",
        p(0.5),
        p(0.9),
        p(0.99),
        p(0.999),
        p(1.0)
    );
    println!("throughput: {:.0} messages/s to clients", delivered as f64 / seconds as f64);
}
