//! Order routing for the gateway: client requests in, venue orders out, executions back to
//! the client that placed the order.
//!
//! * The gateway, not the client, issues ClOrdIDs: clients sharing a venue session never
//!   collide, and ids fit every venue (16 characters, `[0-9a-z]`).
//! * Idempotency: a repeated `(owner, client_id)` returns the existing order instead of
//!   placing a second one.
//! * An order is accepted only on the replica that is currently the ready leader of the
//!   venue's order session; a command must never sit in a queue and reach the venue later.
//!
//! State is in memory ([`OrderTracker`]). Across a failover the new leader does not know the
//! old leader's orders; a durable store (and reconciliation with the venue) is the next step.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use serde::Serialize;
use tokio::sync::{broadcast, mpsc, watch};
use tolmach_model::oms::OrderTracker;
use tolmach_model::order::{CancelOrder, Execution, NewOrder, OrderEvent, OrderStatus};
use tracing::warn;

use crate::driver::{OrderCommand, Role, SessionStatus};

/// An order update for one owner, serialised once.
#[derive(Debug)]
pub struct OrderUpdate {
    pub owner: String,
    pub json: Bytes,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Placed {
    Sent {
        cl_ord_id: String,
    },
    /// Same owner and client id as an earlier order: nothing was sent.
    Duplicate {
        cl_ord_id: String,
        status: OrderStatus,
    },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum OrderError {
    #[error("no order session for venue {0}")]
    NoVenue(String),
    #[error("this replica is not the ready leader of {venue}'s order session (leader: {leader})")]
    NotLeader { venue: String, leader: String },
    #[error("unknown order {0}")]
    Unknown(String),
    #[error("order {0} is already final")]
    Final(String),
    #[error("{0}")]
    Rejected(String),
}

struct Venue {
    tx: mpsc::Sender<OrderCommand>,
    status: watch::Receiver<SessionStatus>,
}

#[derive(Default)]
struct State {
    tracker: OrderTracker,
    by_client: HashMap<(String, String), String>,
    owner_of: HashMap<String, (String, String)>,
    cancel_of: HashMap<String, String>,
}

pub struct OrderRouter {
    venues: Mutex<HashMap<String, Venue>>,
    state: Mutex<State>,
    updates: broadcast::Sender<Arc<OrderUpdate>>,
    counter: AtomicU64,
}

#[derive(Serialize)]
struct UpdateJson<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    client_id: &'a str,
    #[serde(flatten)]
    body: serde_json::Value,
}

impl OrderRouter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            venues: Mutex::new(HashMap::new()),
            state: Mutex::new(State::default()),
            updates: broadcast::channel(4096).0,
            counter: AtomicU64::new(0),
        })
    }

    /// Connects a venue's order session driver.
    pub fn attach(
        self: &Arc<Self>,
        venue: &str,
        tx: mpsc::Sender<OrderCommand>,
        mut events: broadcast::Receiver<OrderEvent>,
        status: watch::Receiver<SessionStatus>,
    ) {
        self.venues.lock().unwrap().insert(venue.to_string(), Venue { tx, status });
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(e) => me.on_event(e),
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!(n, "order events lagged"),
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<OrderUpdate>> {
        self.updates.subscribe()
    }

    /// 16 characters from `[0-9a-z]`: milliseconds and a counter, unique per process.
    fn next_id(&self) -> String {
        let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let mut v = (ms << 16) | (n & 0xffff);
        let mut s = Vec::with_capacity(16);
        while s.len() < 16 {
            s.push(b"0123456789abcdefghijklmnopqrstuvwxyz"[(v % 36) as usize]);
            v /= 36;
        }
        s.reverse();
        String::from_utf8(s).unwrap()
    }

    fn sender(&self, venue: &str) -> Result<mpsc::Sender<OrderCommand>, OrderError> {
        let venues = self.venues.lock().unwrap();
        let v = venues.get(venue).ok_or_else(|| OrderError::NoVenue(venue.into()))?;
        let st = v.status.borrow();
        if st.role != Role::Leader || st.state != "ready" {
            return Err(OrderError::NotLeader {
                venue: venue.into(),
                leader: st.leader_address.clone().or(st.leader.clone()).unwrap_or_else(|| "unknown".into()),
            });
        }
        Ok(v.tx.clone())
    }

    /// Places `order` for `owner` under the client's own id. `order.cl_ord_id` is ignored:
    /// the router issues one.
    pub async fn place(&self, owner: &str, client_id: &str, mut order: NewOrder) -> Result<Placed, OrderError> {
        let key = (owner.to_string(), client_id.to_string());
        {
            let st = self.state.lock().unwrap();
            if let Some(id) = st.by_client.get(&key) {
                let status = st.tracker.get(id).map(|o| o.status).unwrap_or(OrderStatus::PendingNew);
                return Ok(Placed::Duplicate { cl_ord_id: id.clone(), status });
            }
        }
        let tx = self.sender(order.venue.as_str())?;
        order.cl_ord_id = self.next_id();
        let id = order.cl_ord_id.clone();
        {
            let mut st = self.state.lock().unwrap();
            st.tracker.submit(order.clone()).map_err(|e| OrderError::Rejected(e.to_string()))?;
            st.by_client.insert(key.clone(), id.clone());
            st.owner_of.insert(id.clone(), key);
        }
        tx.send(OrderCommand::New(order)).await.map_err(|_| OrderError::Rejected("order session stopped".into()))?;
        Ok(Placed::Sent { cl_ord_id: id })
    }

    /// Cancels the owner's order known by `client_id`. Returns the cancel request's id.
    pub async fn cancel(&self, owner: &str, client_id: &str) -> Result<String, OrderError> {
        let key = (owner.to_string(), client_id.to_string());
        let (cancel, venue) = {
            let st = self.state.lock().unwrap();
            let id = st.by_client.get(&key).ok_or_else(|| OrderError::Unknown(client_id.into()))?;
            let o = st.tracker.get(id).ok_or_else(|| OrderError::Unknown(client_id.into()))?;
            if o.status.is_terminal() {
                return Err(OrderError::Final(client_id.into()));
            }
            let c = CancelOrder {
                venue: o.order.venue.clone(),
                cl_ord_id: String::new(),
                orig_cl_ord_id: o.order.cl_ord_id.clone(),
                symbol: o.order.symbol.clone(),
                side: o.order.side,
                qty: o.order.qty,
                order_id: o.venue_order_id.clone(),
            };
            (c, o.order.venue.to_string())
        };
        let tx = self.sender(&venue)?;
        let mut cancel = cancel;
        cancel.cl_ord_id = self.next_id();
        let id = cancel.cl_ord_id.clone();
        self.state.lock().unwrap().cancel_of.insert(id.clone(), cancel.orig_cl_ord_id.clone());
        tx.send(OrderCommand::Cancel(cancel))
            .await
            .map_err(|_| OrderError::Rejected("order session stopped".into()))?;
        Ok(id)
    }

    /// The owner's orders, as JSON values.
    pub fn orders_of(&self, owner: &str) -> Vec<serde_json::Value> {
        let st = self.state.lock().unwrap();
        st.owner_of
            .iter()
            .filter(|(_, (o, _))| o == owner)
            .filter_map(|(id, (_, client_id))| {
                let t = st.tracker.get(id)?;
                Some(serde_json::json!({
                    "client_id": client_id, "cl_ord_id": id, "venue": t.order.venue, "symbol": t.order.symbol,
                    "side": t.order.side, "qty": t.order.qty.to_string(), "price": t.order.price.map(|p| p.to_string()),
                    "status": t.status, "cum_qty": t.cum_qty.to_string(), "venue_order_id": t.venue_order_id,
                }))
            })
            .collect()
    }

    fn publish(&self, owner: &str, client_id: &str, kind: &'static str, body: serde_json::Value) {
        let json = serde_json::to_vec(&UpdateJson { kind, client_id, body }).expect("serialises");
        let _ = self.updates.send(Arc::new(OrderUpdate { owner: owner.into(), json: Bytes::from(json) }));
    }

    fn owner_for(&self, st: &State, id: &str) -> Option<(String, String)> {
        st.owner_of.get(id).or_else(|| st.cancel_of.get(id).and_then(|orig| st.owner_of.get(orig))).cloned()
    }

    fn on_event(&self, e: OrderEvent) {
        match e {
            OrderEvent::Execution(x) => {
                let mut st = self.state.lock().unwrap();
                let owner = self
                    .owner_for(&st, &x.cl_ord_id)
                    .or_else(|| x.orig_cl_ord_id.as_deref().and_then(|o| self.owner_for(&st, o)));
                if let Err(err) = st.tracker.apply(x.clone()) {
                    warn!(error = %err, "execution report does not match a tracked order");
                }
                drop(st);
                if let Some((owner, client_id)) = owner {
                    self.publish(&owner, &client_id, "execution", execution_json(&x));
                }
            }
            OrderEvent::CancelReject(c) => {
                let st = self.state.lock().unwrap();
                let owner = self.owner_for(&st, &c.cl_ord_id);
                drop(st);
                if let Some((owner, client_id)) = owner {
                    self.publish(
                        &owner,
                        &client_id,
                        "cancel_rejected",
                        serde_json::json!({"cl_ord_id": c.cl_ord_id, "text": c.text}),
                    );
                }
            }
            OrderEvent::Rejected { cl_ord_id, text } => {
                let Some(id) = cl_ord_id else { return };
                let st = self.state.lock().unwrap();
                let owner = self.owner_for(&st, &id);
                drop(st);
                if let Some((owner, client_id)) = owner {
                    self.publish(&owner, &client_id, "rejected", serde_json::json!({"cl_ord_id": id, "text": text}));
                }
            }
        }
    }
}

fn execution_json(x: &Execution) -> serde_json::Value {
    let d = |v: Option<rust_decimal::Decimal>| v.map(|x| x.to_string());
    serde_json::json!({
        "venue": x.venue, "cl_ord_id": x.cl_ord_id, "orig_cl_ord_id": x.orig_cl_ord_id, "order_id": x.order_id,
        "exec_id": x.exec_id, "status": x.status, "symbol": x.symbol, "side": x.side,
        "last_qty": d(x.last_qty), "last_px": d(x.last_px), "cum_qty": d(x.cum_qty), "leaves_qty": d(x.leaves_qty),
        "avg_px": d(x.avg_px), "text": x.text, "transact_time": x.transact_time,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;
    use tolmach_model::order::{OrdType, Side, TimeInForce};
    use tolmach_model::{Symbol, VenueId};

    fn status(ready: bool) -> SessionStatus {
        SessionStatus {
            session: "bn-oe".into(),
            venue: "binance".into(),
            role: Role::Leader,
            state: if ready { "ready" } else { "standby" }.into(),
            leader: None,
            leader_address: None,
            last_error: None,
            next_in: 0,
            next_out: 0,
            ready_since: None,
            quotes: 0,
        }
    }

    fn order() -> NewOrder {
        NewOrder {
            venue: VenueId::new("binance"),
            cl_ord_id: String::new(),
            symbol: Symbol::new("BTC/USDT"),
            side: Side::Buy,
            qty: Decimal::new(1, 3),
            ord_type: OrdType::Limit,
            price: Some(Decimal::new(30000, 0)),
            tif: TimeInForce::Gtc,
            account: None,
        }
    }

    #[tokio::test]
    async fn place_is_idempotent_and_updates_reach_the_owner_only() {
        let r = OrderRouter::new();
        let (tx, mut rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (_st_tx, st_rx) = watch::channel(status(true));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx);
        let mut updates = r.subscribe();

        let Placed::Sent { cl_ord_id } = r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        assert_eq!(cl_ord_id.len(), 16);
        assert!(matches!(rx.recv().await, Some(OrderCommand::New(o)) if o.cl_ord_id == cl_ord_id));
        assert!(matches!(r.place("desk", "c1", order()).await.unwrap(), Placed::Duplicate { .. }));
        assert!(rx.try_recv().is_err(), "no second order at the venue");
        let other = r.place("other-desk", "c1", order()).await.unwrap();
        assert!(matches!(other, Placed::Sent { .. }), "client ids are per owner");
        assert!(matches!(rx.recv().await, Some(OrderCommand::New(_))));

        ev_tx
            .send(OrderEvent::Execution(Execution {
                venue: VenueId::new("binance"),
                cl_ord_id: cl_ord_id.clone(),
                orig_cl_ord_id: None,
                order_id: Some("42".into()),
                exec_id: None,
                status: OrderStatus::New,
                symbol: None,
                side: None,
                last_qty: None,
                last_px: None,
                cum_qty: Some(Decimal::ZERO),
                leaves_qty: None,
                avg_px: None,
                text: None,
                transact_time: None,
            }))
            .unwrap();
        let u = updates.recv().await.unwrap();
        assert_eq!(u.owner, "desk");
        let v: serde_json::Value = serde_json::from_slice(&u.json).unwrap();
        assert_eq!(
            (v["type"].as_str(), v["client_id"].as_str(), v["status"].as_str()),
            (Some("execution"), Some("c1"), Some("new"))
        );

        let cancel_id = r.cancel("desk", "c1").await.unwrap();
        assert!(
            matches!(rx.recv().await, Some(OrderCommand::Cancel(c)) if c.cl_ord_id == cancel_id && c.orig_cl_ord_id == cl_ord_id && c.order_id.as_deref() == Some("42"))
        );
    }

    #[tokio::test]
    async fn refuses_when_not_the_ready_leader() {
        let r = OrderRouter::new();
        let (tx, _rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (_st_tx, st_rx) = watch::channel(status(false));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx);
        assert!(matches!(r.place("desk", "c1", order()).await, Err(OrderError::NotLeader { .. })));
        assert!(matches!(
            r.place("desk", "c2", NewOrder { venue: VenueId::new("lmax"), ..order() }).await,
            Err(OrderError::NoVenue(_))
        ));
    }
}
