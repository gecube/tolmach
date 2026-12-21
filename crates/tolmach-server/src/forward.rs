//! Order forwarding: a standby replica sends order requests to the leader of the venue's
//! order session and relays the resulting updates to its own clients.
//!
//! One WebSocket per order session to that session's leader, authenticated with the relay
//! token (which must be `internal`). Requests carry the owner (`on_behalf_of`) and a `req_id`;
//! the leader answers with an ack or error carrying the same `req_id`. The connection also
//! subscribes to the leader's order feed for the venue, so executions reach clients that are
//! connected to this replica.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::sync::{mpsc, oneshot, watch};
use tokio_tungstenite::tungstenite::Message;
use tolmach_engine::{OrderError, OrderForwarder, OrderRouter, Placed, ReplicaRole, SessionStatus};
use tolmach_model::order::{NewOrder, OrderStatus};
use tracing::{Instrument, info, warn};

use crate::telemetry;

pub struct WsForwarder {
    venue: String,
    conn: Mutex<Option<mpsc::Sender<String>>>,
    pending: Mutex<HashMap<u64, oneshot::Sender<serde_json::Value>>>,
    next: AtomicU64,
    timeout: Duration,
}

impl WsForwarder {
    /// Starts the connection manager for one order session.
    pub fn start(
        venue: &str,
        status: watch::Receiver<SessionStatus>,
        router: Arc<OrderRouter>,
        me: Option<String>,
        token: Option<String>,
        tls: Option<crate::tls::ClientTls>,
        shutdown: watch::Receiver<bool>,
    ) -> Arc<Self> {
        let f = Arc::new(Self {
            venue: venue.to_string(),
            conn: Mutex::new(None),
            pending: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            timeout: Duration::from_secs(5),
        });
        tokio::spawn(f.clone().run(status, router, me, token, tls, shutdown));
        f
    }

    async fn run(
        self: Arc<Self>,
        mut status: watch::Receiver<SessionStatus>,
        router: Arc<OrderRouter>,
        me: Option<String>,
        token: Option<String>,
        tls: Option<crate::tls::ClientTls>,
        mut shutdown: watch::Receiver<bool>,
    ) {
        loop {
            if *shutdown.borrow() {
                return;
            }
            let (role, addr) = {
                let s = status.borrow_and_update();
                (s.role, s.leader_address.clone())
            };
            let target = match (role, addr) {
                (ReplicaRole::Follower, Some(a)) if Some(&a) != me.as_ref() => a,
                _ => {
                    tokio::select! {
                        _ = status.changed() => continue,
                        _ = shutdown.changed() => return,
                    }
                }
            };
            let url = format!("{}://{target}/ws", if tls.is_some() { "wss" } else { "ws" });
            // As for quotes (relay.rs): a leader going away may still be in the lease.
            let connected = tokio::select! {
                r = crate::tls::connect(&url, token.as_deref(), tls.as_ref()) => r,
                _ = crate::relay::leader_moved(&mut status, &target) => continue,
                _ = shutdown.changed() => return,
            };
            match connected {
                Err(e) => warn!(venue = %self.venue, %url, error = %e, "order forwarding: cannot reach the leader"),
                Ok(mut ws) => {
                    info!(venue = %self.venue, %url, "forwarding orders to the leader");
                    let feed = serde_json::json!({"op":"order_feed","venue":self.venue});
                    let (tx, mut rx) = mpsc::channel::<String>(256);
                    if ws.send(Message::Text(feed.to_string().into())).await.is_ok() {
                        *self.conn.lock().unwrap() = Some(tx);
                        loop {
                            tokio::select! {
                                out = rx.recv() => {
                                    let Some(out) = out else { break };
                                    if ws.send(Message::Text(out.into())).await.is_err() { break; }
                                }
                                m = ws.next() => {
                                    let Some(Ok(m)) = m else { break };
                                    let Message::Text(t) = m else { continue };
                                    let Ok(v) = serde_json::from_str::<serde_json::Value>(t.as_str()) else { continue };
                                    if v["type"] == "order_feed" {
                                        let owner = v["owner"].as_str().unwrap_or_default();
                                        let update = serde_json::to_vec(&v["update"]).unwrap_or_default();
                                        router.publish_raw(owner, &self.venue, Bytes::from(update));
                                    } else if let Some(id) = v["req_id"].as_u64()
                                        && let Some(waiter) = self.pending.lock().unwrap().remove(&id) {
                                            let _ = waiter.send(v);
                                        }
                                }
                                _ = crate::relay::leader_moved(&mut status, &target) => break,
                                _ = shutdown.changed() => return,
                            }
                        }
                    }
                    *self.conn.lock().unwrap() = None;
                    // Fail whoever is still waiting: their answer is lost with the connection.
                    self.pending.lock().unwrap().clear();
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                _ = shutdown.changed() => return,
            }
        }
    }

    /// Sends `op` to the leader and waits for its answer, in a span the leader's own span of the
    /// operation continues (the trace context travels in the op).
    async fn call(&self, op: serde_json::Value) -> Result<serde_json::Value, OrderError> {
        let span = tracing::info_span!(
            "forward",
            otel.name = %format_args!("forward {}", op["op"].as_str().unwrap_or("op")),
            otel.kind = "client",
            venue = %self.venue,
        );
        self.call_leader(op).instrument(span).await
    }

    async fn call_leader(&self, mut op: serde_json::Value) -> Result<serde_json::Value, OrderError> {
        if let Some((traceparent, tracestate)) = telemetry::current_context() {
            op["traceparent"] = traceparent.into();
            if let Some(ts) = tracestate {
                op["tracestate"] = ts.into();
            }
        }
        let tx = self.conn.lock().unwrap().clone().ok_or_else(|| OrderError::NotLeader {
            venue: self.venue.clone(),
            detail: "this replica is a standby and has no connection to the leader".into(),
        })?;
        let id = self.next.fetch_add(1, Ordering::Relaxed);
        op["req_id"] = id.into();
        let (wtx, wrx) = oneshot::channel();
        self.pending.lock().unwrap().insert(id, wtx);
        if tx.send(op.to_string()).await.is_err() {
            self.pending.lock().unwrap().remove(&id);
            return Err(OrderError::Rejected("connection to the leader closed".into()));
        }
        match tokio::time::timeout(self.timeout, wrx).await {
            Ok(Ok(v)) if v["type"] == "ack" => Ok(v),
            Ok(Ok(v)) => Err(OrderError::Rejected(v["error"].as_str().unwrap_or("refused by the leader").to_string())),
            Ok(Err(_)) => Err(OrderError::Rejected("connection to the leader closed before it answered".into())),
            Err(_) => {
                self.pending.lock().unwrap().remove(&id);
                Err(OrderError::Rejected("the leader did not answer in time; check the order before retrying".into()))
            }
        }
    }
}

#[async_trait]
impl OrderForwarder for WsForwarder {
    async fn place(&self, owner: &str, client_id: &str, o: NewOrder) -> Result<Placed, OrderError> {
        let op = serde_json::json!({
            "op": "place", "on_behalf_of": owner, "client_id": client_id, "venue": o.venue, "symbol": o.symbol,
            "side": o.side, "qty": o.qty.to_string(), "type": o.ord_type, "price": o.price.map(|p| p.to_string()),
            "tif": o.tif, "account": o.account,
        });
        let v = self.call(op).await?;
        let cl_ord_id = v["cl_ord_id"].as_str().unwrap_or_default().to_string();
        if v["duplicate"].as_bool() == Some(true) {
            let status: OrderStatus = serde_json::from_value(v["status"].clone()).unwrap_or(OrderStatus::PendingNew);
            return Ok(Placed::Duplicate { cl_ord_id, status });
        }
        Ok(Placed::Sent { cl_ord_id })
    }

    async fn cancel(&self, owner: &str, client_id: &str) -> Result<String, OrderError> {
        let v = self.call(serde_json::json!({"op":"cancel","on_behalf_of":owner,"client_id":client_id})).await?;
        Ok(v["cl_ord_id"].as_str().unwrap_or_default().to_string())
    }
}
