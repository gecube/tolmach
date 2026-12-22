//! Order routing for the gateway: client requests in, venue orders out, executions back to
//! the client that placed the order.
//!
//! * The gateway, not the client, issues ClOrdIDs: 16 characters of `[0-9a-z]`, two of them
//!   naming the replica, so ids from different replicas never collide in a shared store.
//! * Idempotency: a repeated `(owner, client_id)` returns the existing order. The
//!   [`OrderStore`] enforces it, so it holds across replicas with a shared database.
//! * An order goes to a venue session only on the replica that is that session's ready
//!   leader. Other replicas forward the request to the leader ([`OrderForwarder`]); with no
//!   leader reachable the request is refused. A command never waits in a queue: an order that
//!   reaches the venue minutes later, after a failover, is worse than a clear refusal.
//! * When a replica becomes the ready leader of an order session it reconciles: it asks the
//!   venue for the status of every open order in the store (where the venue supports it).
//! * An execution report for a ClOrdID the store does not know (an order placed before the
//!   gateway took the session over, or by another client on the same login) reaches no owner.
//!   It is counted and published under the empty owner, so only a token that may see every
//!   owner's orders receives it.
//! * An order the venue has not answered within the ack timeout (10 s by default), a cancel
//!   it has not answered, or an order the venue says it does not know, is flagged **in
//!   doubt**: an `in_doubt` update goes to its owner and the gateway asks the venue for its
//!   status. Its state is left as it was, never guessed, so a late fill still applies.
//! * ClOrdIDs follow the venue's [`ClOrdIdFormat`]: shorter ids (down to 11 characters) and
//!   upper case for venues that need them.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::Serialize;
use tokio::sync::{broadcast, mpsc, watch};
use tolmach_model::order::{CancelOrder, Execution, NewOrder, OrderEvent, OrderStatus};
pub use tolmach_venue::ClOrdIdFormat;
use tracing::{debug, info, warn};

use crate::driver::{OrderCommand, Role, SessionStatus};
use crate::store::{Inserted, OrderRecord, OrderStore};

/// An order update for one owner, serialised once.
#[derive(Debug)]
pub struct OrderUpdate {
    pub owner: String,
    pub venue: String,
    pub json: Bytes,
    /// Produced by this replica's own order session (not relayed from another replica).
    /// Only local updates are fed to other replicas, which prevents relay loops.
    pub local: bool,
}

#[derive(Debug, PartialEq, Eq, Clone)]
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

#[derive(Debug, thiserror::Error, PartialEq, Eq, Clone)]
pub enum OrderError {
    #[error("no order session for venue {0}")]
    NoVenue(String),
    #[error("no ready leader for {venue}'s order session ({detail})")]
    NotLeader { venue: String, detail: String },
    #[error("unknown order {0}")]
    Unknown(String),
    #[error("order {0} is already final")]
    Final(String),
    #[error("{0}")]
    Rejected(String),
}

/// Sends a request to the replica that leads a venue's order session.
#[async_trait]
pub trait OrderForwarder: Send + Sync {
    async fn place(&self, owner: &str, client_id: &str, order: NewOrder) -> Result<Placed, OrderError>;
    async fn cancel(&self, owner: &str, client_id: &str) -> Result<String, OrderError>;
}

struct Venue {
    tx: mpsc::Sender<OrderCommand>,
    status: watch::Receiver<SessionStatus>,
    forwarder: Option<Arc<dyn OrderForwarder>>,
    reconciler: Option<Arc<dyn tolmach_venue::Reconciler>>,
    id_format: ClOrdIdFormat,
}

pub struct OrderRouter {
    me: Weak<OrderRouter>,
    venues: Mutex<HashMap<String, Venue>>,
    store: Arc<dyn OrderStore>,
    updates: broadcast::Sender<Arc<OrderUpdate>>,
    counter: AtomicU64,
    /// The last short id issued (time-based, strictly increasing).
    last_short: AtomicU64,
    node: [u8; 2],
    unknown_executions: AtomicU64,
    in_doubt: AtomicU64,
    ack_timeout_ms: AtomicU64,
    /// Cancel requests sent and not yet answered.
    pending_cancels: Mutex<HashSet<String>>,
}

/// The default time a venue has to answer an order or a cancel before it is in doubt.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// 2026-01-01T00:00:00Z: the epoch of short ClOrdIDs.
const SHORT_ID_EPOCH_MS: u64 = 1_767_225_600_000;

#[derive(Serialize)]
struct UpdateJson<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    client_id: &'a str,
    #[serde(flatten)]
    body: serde_json::Value,
}

const B36: &[u8] = b"0123456789abcdefghijklmnopqrstuvwxyz";
const B36U: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";

fn ready(st: &SessionStatus) -> bool {
    st.role == Role::Leader && st.state == "ready"
}

impl OrderRouter {
    /// `node` names this replica (its identity); two characters of its hash go into ids.
    pub fn new(store: Arc<dyn OrderStore>, node: &str) -> Arc<Self> {
        let h = node.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            venues: Mutex::new(HashMap::new()),
            store,
            updates: broadcast::channel(4096).0,
            counter: AtomicU64::new(0),
            last_short: AtomicU64::new(0),
            node: [B36[(h % 36) as usize], B36[((h / 36) % 36) as usize]],
            unknown_executions: AtomicU64::new(0),
            in_doubt: AtomicU64::new(0),
            ack_timeout_ms: AtomicU64::new(DEFAULT_ACK_TIMEOUT.as_millis() as u64),
            pending_cancels: Mutex::new(HashSet::new()),
        })
    }

    /// Connects a venue's order session driver on this replica.
    pub fn attach(
        self: &Arc<Self>,
        venue: &str,
        tx: mpsc::Sender<OrderCommand>,
        mut events: broadcast::Receiver<OrderEvent>,
        mut status: watch::Receiver<SessionStatus>,
        reconciler: Option<Arc<dyn tolmach_venue::Reconciler>>,
    ) {
        self.venues.lock().unwrap().insert(
            venue.to_string(),
            Venue { tx, status: status.clone(), forwarder: None, reconciler, id_format: ClOrdIdFormat::default() },
        );
        let me = self.clone();
        tokio::spawn(async move {
            loop {
                match events.recv().await {
                    Ok(e) => me.on_event(e).await,
                    Err(broadcast::error::RecvError::Lagged(n)) => warn!(n, "order events lagged"),
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
        });
        let me = self.clone();
        let venue = venue.to_string();
        tokio::spawn(async move {
            let mut was_ready = false;
            loop {
                let now_ready = ready(&status.borrow_and_update());
                if now_ready && !was_ready {
                    me.reconcile(&venue).await;
                }
                was_ready = now_ready;
                if status.changed().await.is_err() {
                    return;
                }
            }
        });
    }

    /// How ClOrdIDs for `venue` must look (from its plugin's [`tolmach_venue::Venue::cl_ord_id_format`]).
    pub fn set_cl_ord_id_format(&self, venue: &str, f: ClOrdIdFormat) {
        if let Some(v) = self.venues.lock().unwrap().get_mut(venue) {
            v.id_format = f;
        }
    }

    /// How long a venue has to answer an order or a cancel before it is in doubt.
    pub fn set_ack_timeout(&self, d: Duration) {
        self.ack_timeout_ms.store(d.as_millis().max(1) as u64, Ordering::Relaxed);
    }

    /// Orders and cancels flagged in doubt so far.
    pub fn in_doubt(&self) -> u64 {
        self.in_doubt.load(Ordering::Relaxed)
    }

    fn id_format(&self, venue: &str) -> ClOrdIdFormat {
        self.venues.lock().unwrap().get(venue).map(|v| v.id_format).unwrap_or_default()
    }

    /// Where to send requests when this replica does not lead the venue's order session.
    pub fn set_forwarder(&self, venue: &str, f: Arc<dyn OrderForwarder>) {
        if let Some(v) = self.venues.lock().unwrap().get_mut(venue) {
            v.forwarder = Some(f);
        }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Arc<OrderUpdate>> {
        self.updates.subscribe()
    }

    /// Republishes an update that another replica produced (forwarded order flow).
    pub fn publish_raw(&self, owner: &str, venue: &str, json: Bytes) {
        let _ =
            self.updates.send(Arc::new(OrderUpdate { owner: owner.into(), venue: venue.into(), json, local: false }));
    }

    fn next_id(&self, f: ClOrdIdFormat) -> String {
        let alphabet = if f.uppercase { B36U } else { B36 };
        let ms = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as u64;
        let len = f.max_len.clamp(ClOrdIdFormat::MIN_LEN, 16);
        let (mut v, body) = if len >= 16 {
            let n = self.counter.fetch_add(1, Ordering::Relaxed);
            ((ms << 16) | (n & 0xffff), 14)
        } else {
            // Milliseconds since 2026 with 8 bits of room below, strictly increasing: unique
            // on this replica even for bursts, and 9 characters last until 2038.
            let floor = ms.saturating_sub(SHORT_ID_EPOCH_MS) << 8;
            let mut prev = self.last_short.load(Ordering::Relaxed);
            let next = loop {
                let next = floor.max(prev + 1);
                match self.last_short.compare_exchange_weak(prev, next, Ordering::Relaxed, Ordering::Relaxed) {
                    Ok(_) => break next,
                    Err(p) => prev = p,
                }
            };
            (next, len - 2)
        };
        let mut s = vec![0u8; body];
        for c in s.iter_mut().rev() {
            *c = alphabet[(v % 36) as usize];
            v /= 36;
        }
        let node = self.node.map(|c| if f.uppercase { c.to_ascii_uppercase() } else { c });
        let mut id = String::with_capacity(len);
        id.push(node[0] as char);
        id.push(node[1] as char);
        id.push_str(std::str::from_utf8(&s).expect("ascii"));
        id
    }

    /// The local sender if this replica leads the session; otherwise the forwarder.
    fn route(&self, venue: &str) -> Result<Result<mpsc::Sender<OrderCommand>, Arc<dyn OrderForwarder>>, OrderError> {
        let venues = self.venues.lock().unwrap();
        let v = venues.get(venue).ok_or_else(|| OrderError::NoVenue(venue.into()))?;
        let st = v.status.borrow();
        if ready(&st) {
            return Ok(Ok(v.tx.clone()));
        }
        match (&v.forwarder, st.role) {
            (Some(f), Role::Follower) => Ok(Err(f.clone())),
            _ => Err(OrderError::NotLeader {
                venue: venue.into(),
                detail: format!(
                    "this replica: {} {}",
                    if st.role == Role::Leader { "leader" } else { "follower" },
                    st.state
                ),
            }),
        }
    }

    fn store_err(e: impl std::fmt::Display) -> OrderError {
        OrderError::Rejected(e.to_string())
    }

    /// Places `order` for `owner` under the client's own id. `order.cl_ord_id` is ignored:
    /// the router issues one.
    pub async fn place(&self, owner: &str, client_id: &str, mut order: NewOrder) -> Result<Placed, OrderError> {
        if let Some(r) = self.store.by_client(owner, client_id).await.map_err(Self::store_err)? {
            return Ok(Placed::Duplicate { cl_ord_id: r.order.cl_ord_id, status: r.status });
        }
        let tx = match self.route(order.venue.as_str())? {
            Ok(tx) => tx,
            Err(fwd) => return fwd.place(owner, client_id, order).await,
        };
        order.cl_ord_id = self.next_id(self.id_format(order.venue.as_str()));
        let id = order.cl_ord_id.clone();
        match self.store.insert(&OrderRecord::new(owner, client_id, order.clone())).await.map_err(Self::store_err)? {
            Inserted::Existing(r) => return Ok(Placed::Duplicate { cl_ord_id: r.order.cl_ord_id, status: r.status }),
            Inserted::New => {}
        }
        if tx.send(OrderCommand::New(order)).await.is_err() {
            let _ = self.store.mark(&id, OrderStatus::Rejected, Some("order session stopped")).await;
            return Err(OrderError::Rejected("order session stopped".into()));
        }
        self.watch_ack(id.clone(), None);
        Ok(Placed::Sent { cl_ord_id: id })
    }

    /// Cancels the owner's order known by `client_id`. Returns the cancel request's id.
    pub async fn cancel(&self, owner: &str, client_id: &str) -> Result<String, OrderError> {
        let rec = self
            .store
            .by_client(owner, client_id)
            .await
            .map_err(Self::store_err)?
            .ok_or_else(|| OrderError::Unknown(client_id.into()))?;
        if rec.status.is_terminal() {
            return Err(OrderError::Final(client_id.into()));
        }
        let tx = match self.route(rec.order.venue.as_str())? {
            Ok(tx) => tx,
            Err(fwd) => return fwd.cancel(owner, client_id).await,
        };
        let cancel = CancelOrder {
            venue: rec.order.venue.clone(),
            cl_ord_id: self.next_id(self.id_format(rec.order.venue.as_str())),
            orig_cl_ord_id: rec.order.cl_ord_id.clone(),
            symbol: rec.order.symbol.clone(),
            side: rec.order.side,
            qty: rec.order.qty,
            order_id: rec.venue_order_id.clone(),
        };
        let id = cancel.cl_ord_id.clone();
        self.store.add_cancel(&id, &cancel.orig_cl_ord_id).await.map_err(Self::store_err)?;
        let orig = cancel.orig_cl_ord_id.clone();
        self.pending_cancels.lock().unwrap().insert(id.clone());
        if tx.send(OrderCommand::Cancel(cancel)).await.is_err() {
            self.pending_cancels.lock().unwrap().remove(&id);
            return Err(OrderError::Rejected("order session stopped".into()));
        }
        self.watch_ack(orig, Some(id.clone()));
        Ok(id)
    }

    /// After the ack timeout: an order still PendingNew, or a cancel still unanswered, is in
    /// doubt. `cancel` is the cancel request's id when watching a cancel.
    fn watch_ack(&self, cl_ord_id: String, cancel: Option<String>) {
        let Some(me) = self.me.upgrade() else { return };
        let wait = Duration::from_millis(self.ack_timeout_ms.load(Ordering::Relaxed));
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let Ok(Some(rec)) = me.store.by_cl_ord_id(&cl_ord_id).await else { return };
            let secs = wait.as_secs_f64();
            match cancel {
                None if rec.status == OrderStatus::PendingNew => {
                    me.flag(&rec, &format!("no answer from the venue within {secs} s"), true);
                }
                Some(c) if me.pending_cancels.lock().unwrap().remove(&c) && rec.is_open() => {
                    me.flag(&rec, &format!("no answer to cancel {c} within {secs} s"), true);
                }
                _ => {}
            }
        });
    }

    /// Tells the owner the order's state is unknown and counts it. `ask`: also ask the venue
    /// for its status (not when this already is the venue's answer, which would loop).
    fn flag(&self, rec: &OrderRecord, why: &str, ask: bool) {
        self.in_doubt.fetch_add(1, Ordering::Relaxed);
        warn!(owner = %rec.owner, cl_ord_id = %rec.order.cl_ord_id, status = ?rec.status, why, "order in doubt");
        self.publish(
            rec,
            "in_doubt",
            serde_json::json!({"cl_ord_id": rec.order.cl_ord_id, "status": rec.status, "text": why}),
        );
        if ask && let Some(me) = self.me.upgrade() {
            let rec = rec.clone();
            tokio::spawn(async move { me.status_of(&rec).await });
        }
    }

    /// Execution reports that matched no order in the store.
    pub fn unknown_executions(&self) -> u64 {
        self.unknown_executions.load(Ordering::Relaxed)
    }

    /// The owner's orders, as JSON values.
    pub async fn orders_of(&self, owner: &str) -> Vec<serde_json::Value> {
        Self::listing(self.store.list(owner).await)
    }

    /// Every owner's orders, as JSON values, each with its `owner`.
    pub async fn all_orders(&self) -> Vec<serde_json::Value> {
        Self::listing(self.store.list_all().await)
    }

    fn listing(recs: Result<Vec<OrderRecord>, crate::store::StoreError>) -> Vec<serde_json::Value> {
        let recs = match recs {
            Ok(r) => r,
            Err(e) => {
                warn!(error = %e, "listing orders");
                return Vec::new();
            }
        };
        recs.iter()
            .map(|t| {
                serde_json::json!({
                    "owner": t.owner, "client_id": t.client_id, "cl_ord_id": t.order.cl_ord_id, "venue": t.order.venue,
                    "symbol": t.order.symbol, "side": t.order.side, "qty": t.order.qty.to_string(),
                    "price": t.order.price.map(|p| p.to_string()), "status": t.status,
                    "cum_qty": t.cum_qty.to_string(), "avg_px": t.avg_px.map(|p| p.to_string()),
                    "venue_order_id": t.venue_order_id, "text": t.text,
                })
            })
            .collect()
    }

    fn publish(&self, rec: &OrderRecord, kind: &'static str, body: serde_json::Value) {
        let json = serde_json::to_vec(&UpdateJson { kind, client_id: &rec.client_id, body }).expect("serialises");
        let _ = self.updates.send(Arc::new(OrderUpdate {
            owner: rec.owner.clone(),
            venue: rec.order.venue.to_string(),
            json: Bytes::from(json),
            local: true,
        }));
    }

    /// Asks the venue for the status of every open order we know of: after a failover the
    /// new leader may have missed execution reports.
    async fn reconcile(&self, venue: &str) {
        let open = match self.store.open(venue).await {
            Ok(o) => o,
            Err(e) => {
                warn!(%venue, error = %e, "cannot load open orders to reconcile");
                return;
            }
        };
        if open.is_empty() {
            return;
        }
        info!(%venue, orders = open.len(), "reconciling open orders with the venue");
        for r in open {
            self.status_of(&r).await;
        }
    }

    /// Asks the venue for one order's state: out of band if the venue has a reconciler,
    /// else with an OrderStatusRequest on the session. Only the replica leading the session.
    async fn status_of(&self, r: &OrderRecord) {
        let venue = r.order.venue.as_str();
        let (tx, rec) = match self.venues.lock().unwrap().get(venue) {
            Some(v) if ready(&v.status.borrow()) => (v.tx.clone(), v.reconciler.clone()),
            _ => return,
        };
        match rec {
            // Out of band (REST): apply the answer as an execution report.
            Some(rec) => match rec.order_status(&r.order, r.venue_order_id.as_deref()).await {
                Ok(Some(x)) => self.on_event(OrderEvent::Execution(x)).await,
                Ok(None) => self.flag(r, "the venue does not know this open order", false),
                Err(e) => warn!(%venue, cl_ord_id = %r.order.cl_ord_id, error = %e, "status query failed"),
            },
            // In band: OrderStatusRequest over the FIX session.
            None => {
                let _ =
                    tx.send(OrderCommand::Status { order: r.order.clone(), order_id: r.venue_order_id.clone() }).await;
            }
        }
    }

    async fn on_event(&self, e: OrderEvent) {
        match e {
            OrderEvent::Execution(x) => {
                // A report on a cancel's id answers that cancel.
                self.pending_cancels.lock().unwrap().remove(&x.cl_ord_id);
                match self.store.apply(&x).await {
                    Ok(Some(a)) if a.repeat => {
                        debug!(cl_ord_id = %x.cl_ord_id, exec_id = ?x.exec_id, "execution report seen before: not published again")
                    }
                    Ok(Some(a)) => self.publish(&a.record, "execution", execution_json(&x, &a.record)),
                    Ok(None) => {
                        self.unknown_executions.fetch_add(1, Ordering::Relaxed);
                        warn!(cl_ord_id = %x.cl_ord_id, "execution report for an order we do not know");
                        let json = serde_json::to_vec(&UpdateJson {
                            kind: "unknown_execution",
                            client_id: "",
                            body: unknown_execution_json(&x),
                        })
                        .expect("serialises");
                        let _ = self.updates.send(Arc::new(OrderUpdate {
                            owner: String::new(),
                            venue: x.venue.to_string(),
                            json: Bytes::from(json),
                            local: true,
                        }));
                    }
                    Err(err) => warn!(error = %err, "storing an execution report"),
                }
            }
            OrderEvent::CancelReject(c) => {
                self.pending_cancels.lock().unwrap().remove(&c.cl_ord_id);
                if let Ok(Some(rec)) = self.store.by_cl_ord_id(&c.cl_ord_id).await {
                    self.publish(
                        &rec,
                        "cancel_rejected",
                        serde_json::json!({"cl_ord_id": c.cl_ord_id, "text": c.text, "reason": c.reason}),
                    );
                    if c.order_unknown && rec.is_open() {
                        self.flag(&rec, "the venue refused the cancel: it does not know the order", true);
                    }
                }
            }
            OrderEvent::InDoubt { cl_ord_id, text } => match self.store.by_cl_ord_id(&cl_ord_id).await {
                Ok(Some(rec)) if rec.is_open() => self.flag(&rec, &text, false),
                Ok(Some(_)) => {}
                _ => warn!(%cl_ord_id, %text, "in-doubt answer for an order we do not know"),
            },
            OrderEvent::Rejected { cl_ord_id, text } => {
                let Some(id) = cl_ord_id else { return };
                self.pending_cancels.lock().unwrap().remove(&id);
                let Ok(Some(rec)) = self.store.by_cl_ord_id(&id).await else { return };
                if rec.order.cl_ord_id == id {
                    // The order itself was refused before reaching the venue.
                    let _ = self.store.mark(&id, OrderStatus::Rejected, Some(&text)).await;
                    self.publish(&rec, "rejected", serde_json::json!({"cl_ord_id": id, "text": text}));
                } else {
                    // A cancel request was refused; the order stands.
                    self.publish(&rec, "cancel_rejected", serde_json::json!({"cl_ord_id": id, "text": text}));
                }
            }
        }
    }
}

/// An execution report that matched no order: only what the venue said.
fn unknown_execution_json(x: &Execution) -> serde_json::Value {
    let d = |v: Option<rust_decimal::Decimal>| v.map(|x| x.to_string());
    serde_json::json!({
        "venue": x.venue, "cl_ord_id": x.cl_ord_id, "orig_cl_ord_id": x.orig_cl_ord_id, "order_id": x.order_id,
        "exec_id": x.exec_id, "status": x.status, "symbol": x.symbol, "side": x.side,
        "last_qty": d(x.last_qty), "last_px": d(x.last_px), "cum_qty": d(x.cum_qty), "leaves_qty": d(x.leaves_qty),
        "avg_px": d(x.avg_px), "text": x.text, "transact_time": x.transact_time,
        "settl_date": x.settl_date, "trade_date": x.trade_date,
    })
}

fn execution_json(x: &Execution, rec: &OrderRecord) -> serde_json::Value {
    let d = |v: Option<rust_decimal::Decimal>| v.map(|x| x.to_string());
    serde_json::json!({
        "venue": x.venue, "cl_ord_id": x.cl_ord_id, "orig_cl_ord_id": x.orig_cl_ord_id, "order_id": x.order_id,
        "exec_id": x.exec_id, "status": x.status, "order_status": rec.status,
        // The order's own canonical symbol: the venue may report its wire name.
        "symbol": rec.order.symbol, "side": x.side.unwrap_or(rec.order.side),
        "last_qty": d(x.last_qty), "last_px": d(x.last_px), "cum_qty": d(x.cum_qty), "leaves_qty": d(x.leaves_qty),
        "avg_px": d(x.avg_px), "text": x.text, "transact_time": x.transact_time,
        "settl_date": x.settl_date, "trade_date": x.trade_date,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryOrderStore;
    use rust_decimal::Decimal;
    use tolmach_model::order::{OrdType, Side, TimeInForce};
    use tolmach_model::{Symbol, VenueId};

    fn status(role: Role, state: &str) -> SessionStatus {
        SessionStatus {
            session: "bn-oe".into(),
            venue: "binance".into(),
            role,
            state: state.into(),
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

    fn exec(id: &str, status: OrderStatus) -> Execution {
        Execution {
            venue: VenueId::new("binance"),
            cl_ord_id: id.into(),
            orig_cl_ord_id: None,
            order_id: Some("42".into()),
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

    /// Next command that is not a reconciliation status request.
    async fn next_cmd(rx: &mut mpsc::Receiver<OrderCommand>) -> Option<OrderCommand> {
        loop {
            match rx.recv().await {
                Some(OrderCommand::Status { .. }) => continue,
                other => return other,
            }
        }
    }

    #[test]
    fn short_upper_case_ids_for_venues_that_need_them() {
        let r = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "replica-a");
        let f = ClOrdIdFormat { max_len: 11, uppercase: true };
        let ids: Vec<String> = (0..20_000).map(|_| r.next_id(f)).collect();
        assert!(ids.iter().all(|i| i.len() == 11 && i.bytes().all(|b| b.is_ascii_digit() || b.is_ascii_uppercase())));
        let unique: HashSet<_> = ids.iter().collect();
        assert_eq!(unique.len(), ids.len(), "a burst never repeats an id");
        assert!(ids.windows(2).all(|w| w[0][2..] < w[1][2..]), "time part strictly increasing");
        let d = r.next_id(ClOrdIdFormat::default());
        assert!(d.len() == 16 && !d.bytes().any(|b| b.is_ascii_uppercase()), "default unchanged: {d}");
        let tiny = r.next_id(ClOrdIdFormat { max_len: 4, uppercase: false });
        assert_eq!(tiny.len(), ClOrdIdFormat::MIN_LEN, "never shorter than the minimum");
    }

    struct Rig {
        r: Arc<OrderRouter>,
        rx: mpsc::Receiver<OrderCommand>,
        ev: broadcast::Sender<OrderEvent>,
        updates: broadcast::Receiver<Arc<OrderUpdate>>,
        _st: watch::Sender<SessionStatus>,
    }

    /// A ready leader with nothing open, its start-up reconciliation already done.
    async fn rig(ack: Duration) -> Rig {
        let r = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "replica-a");
        r.set_ack_timeout(ack);
        let (tx, rx) = mpsc::channel(16);
        let (ev, _) = broadcast::channel(16);
        let (st, st_rx) = watch::channel(status(Role::Leader, "ready"));
        r.attach("binance", tx, ev.subscribe(), st_rx, None);
        let updates = r.subscribe();
        tokio::time::sleep(Duration::from_millis(20)).await;
        Rig { r, rx, ev, updates, _st: st }
    }

    async fn next_update(u: &mut broadcast::Receiver<Arc<OrderUpdate>>) -> serde_json::Value {
        let x = tokio::time::timeout(Duration::from_secs(2), u.recv()).await.expect("an update").unwrap();
        serde_json::from_slice(&x.json).unwrap()
    }

    async fn status_request(rx: &mut mpsc::Receiver<OrderCommand>) -> Option<String> {
        loop {
            match tokio::time::timeout(Duration::from_millis(300), rx.recv()).await {
                Ok(Some(OrderCommand::Status { order, .. })) => return Some(order.cl_ord_id),
                Ok(Some(_)) => continue,
                _ => return None,
            }
        }
    }

    #[tokio::test]
    async fn an_unanswered_order_is_in_doubt_and_a_late_fill_still_applies() {
        let mut g = rig(Duration::from_millis(50)).await;
        let Placed::Sent { cl_ord_id } = g.r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        let v = next_update(&mut g.updates).await;
        assert_eq!((v["type"].as_str(), v["status"].as_str()), (Some("in_doubt"), Some("pending_new")), "{v}");
        assert_eq!(g.r.in_doubt(), 1);
        assert_eq!(status_request(&mut g.rx).await.as_deref(), Some(cl_ord_id.as_str()), "the venue is asked");
        // Nothing was assumed: the fill that arrives late is applied.
        g.ev.send(OrderEvent::Execution(exec(&cl_ord_id, OrderStatus::Filled))).unwrap();
        assert_eq!(next_update(&mut g.updates).await["order_status"], "filled");
    }

    #[tokio::test]
    async fn an_answered_order_is_never_in_doubt() {
        let mut g = rig(Duration::from_millis(50)).await;
        let Placed::Sent { cl_ord_id } = g.r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        g.ev.send(OrderEvent::Execution(exec(&cl_ord_id, OrderStatus::New))).unwrap();
        assert_eq!(next_update(&mut g.updates).await["type"], "execution");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(g.r.in_doubt(), 0);
        assert!(g.updates.try_recv().is_err(), "no in_doubt");
        assert_eq!(status_request(&mut g.rx).await, None, "nothing to ask");
    }

    #[tokio::test]
    async fn cancels_unanswered_or_refused_as_unknown_are_in_doubt() {
        let mut g = rig(Duration::from_millis(50)).await;
        let Placed::Sent { cl_ord_id } = g.r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        g.ev.send(OrderEvent::Execution(exec(&cl_ord_id, OrderStatus::New))).unwrap();
        next_update(&mut g.updates).await;

        // Unanswered cancel.
        g.r.cancel("desk", "c1").await.unwrap();
        let v = next_update(&mut g.updates).await;
        assert_eq!(v["type"], "in_doubt", "{v}");
        assert!(v["text"].as_str().unwrap().contains("no answer to cancel"), "{v}");

        // A cancel refused because the venue does not know the order.
        let cancel_id = g.r.cancel("desk", "c1").await.unwrap();
        g.ev.send(OrderEvent::CancelReject(tolmach_model::order::CancelReject {
            venue: VenueId::new("binance"),
            cl_ord_id: cancel_id.clone(),
            orig_cl_ord_id: Some(cl_ord_id.clone()),
            text: Some("unknown order".into()),
            reason: Some("1".into()),
            order_unknown: true,
        }))
        .unwrap();
        let v = next_update(&mut g.updates).await;
        assert_eq!((v["type"].as_str(), v["reason"].as_str()), (Some("cancel_rejected"), Some("1")), "{v}");
        assert_eq!(next_update(&mut g.updates).await["type"], "in_doubt");
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(g.r.in_doubt(), 2, "the refused cancel is not also flagged as unanswered");
    }

    #[tokio::test]
    async fn the_venue_saying_it_does_not_know_an_order_flags_it_without_asking_again() {
        let mut g = rig(Duration::from_secs(60)).await;
        let Placed::Sent { cl_ord_id } = g.r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        while g.rx.try_recv().is_ok() {}
        g.ev.send(OrderEvent::InDoubt { cl_ord_id: cl_ord_id.clone(), text: "status: unknown order".into() }).unwrap();
        let v = next_update(&mut g.updates).await;
        assert_eq!((v["type"].as_str(), v["text"].as_str()), (Some("in_doubt"), Some("status: unknown order")));
        assert_eq!(status_request(&mut g.rx).await, None, "an answer to a status request does not ask again");
    }

    #[tokio::test]
    async fn an_execution_for_an_unknown_order_reaches_no_owner() {
        let r = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "replica-a");
        let (tx, _rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (_st_tx, st_rx) = watch::channel(status(Role::Leader, "ready"));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx, None);
        let mut updates = r.subscribe();
        ev_tx.send(OrderEvent::Execution(exec("placed-elsewhere", OrderStatus::Filled))).unwrap();
        let u = updates.recv().await.unwrap();
        assert_eq!(u.owner, "", "published under the empty owner");
        let v: serde_json::Value = serde_json::from_slice(&u.json).unwrap();
        assert_eq!(
            (v["type"].as_str(), v["cl_ord_id"].as_str()),
            (Some("unknown_execution"), Some("placed-elsewhere"))
        );
        assert_eq!(r.unknown_executions(), 1);
        assert!(r.all_orders().await.is_empty(), "nothing stored");
    }

    #[tokio::test]
    async fn place_is_idempotent_and_updates_reach_the_owner_only() {
        let r = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "replica-a");
        let (tx, mut rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (_st_tx, st_rx) = watch::channel(status(Role::Leader, "ready"));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx, None);
        let mut updates = r.subscribe();

        let Placed::Sent { cl_ord_id } = r.place("desk", "c1", order()).await.unwrap() else { panic!() };
        assert_eq!(cl_ord_id.len(), 16);
        assert!(matches!(next_cmd(&mut rx).await, Some(OrderCommand::New(o)) if o.cl_ord_id == cl_ord_id));
        assert!(matches!(r.place("desk", "c1", order()).await.unwrap(), Placed::Duplicate { .. }));
        assert!(!matches!(rx.try_recv(), Ok(OrderCommand::New(_))), "no second order at the venue");
        assert!(
            matches!(r.place("other-desk", "c1", order()).await.unwrap(), Placed::Sent { .. }),
            "ids are per owner"
        );
        assert!(matches!(next_cmd(&mut rx).await, Some(OrderCommand::New(_))));

        ev_tx.send(OrderEvent::Execution(exec(&cl_ord_id, OrderStatus::New))).unwrap();
        let u = updates.recv().await.unwrap();
        assert_eq!(u.owner, "desk");
        let v: serde_json::Value = serde_json::from_slice(&u.json).unwrap();
        assert_eq!(
            (v["type"].as_str(), v["client_id"].as_str(), v["status"].as_str()),
            (Some("execution"), Some("c1"), Some("new"))
        );
        assert_eq!(v["symbol"].as_str(), Some("BTC/USDT"), "filled in from the order");

        let cancel_id = r.cancel("desk", "c1").await.unwrap();
        match next_cmd(&mut rx).await {
            Some(OrderCommand::Cancel(c)) => {
                assert_eq!((c.cl_ord_id.as_str(), c.orig_cl_ord_id.as_str()), (cancel_id.as_str(), cl_ord_id.as_str()));
                assert_eq!(c.order_id.as_deref(), Some("42"));
            }
            Some(OrderCommand::New(o)) => panic!("got New {}", o.cl_ord_id),
            Some(OrderCommand::Status { .. }) => panic!("got Status"),
            None => panic!("closed"),
        }
    }

    #[tokio::test]
    async fn ids_from_two_replicas_differ() {
        let a = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "tolmach-566c8ffc4b-q9w8j");
        let b = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "tolmach-566c8ffc4b-h2ltv");
        assert_ne!(a.next_id(ClOrdIdFormat::default())[..2], b.next_id(ClOrdIdFormat::default())[..2]);
    }

    struct Fwd(Mutex<Vec<String>>);
    #[async_trait]
    impl OrderForwarder for Fwd {
        async fn place(&self, owner: &str, client_id: &str, _o: NewOrder) -> Result<Placed, OrderError> {
            self.0.lock().unwrap().push(format!("place {owner} {client_id}"));
            Ok(Placed::Sent { cl_ord_id: "zzforwarded0001".into() })
        }
        async fn cancel(&self, owner: &str, client_id: &str) -> Result<String, OrderError> {
            self.0.lock().unwrap().push(format!("cancel {owner} {client_id}"));
            Ok("zzcancel".into())
        }
    }

    #[tokio::test]
    async fn follower_forwards_and_standalone_refuses() {
        let r = OrderRouter::new(Arc::new(MemoryOrderStore::new()), "b");
        let (tx, mut rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (_st_tx, st_rx) = watch::channel(status(Role::Follower, "standby"));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx, None);
        assert!(matches!(r.place("desk", "c1", order()).await, Err(OrderError::NotLeader { .. })));
        let fwd = Arc::new(Fwd(Mutex::new(vec![])));
        r.set_forwarder("binance", fwd.clone());
        assert_eq!(r.place("desk", "c1", order()).await.unwrap(), Placed::Sent { cl_ord_id: "zzforwarded0001".into() });
        assert!(rx.try_recv().is_err(), "nothing sent locally");
        assert_eq!(fwd.0.lock().unwrap().as_slice(), ["place desk c1"]);
        assert!(matches!(
            r.place("desk", "c2", NewOrder { venue: VenueId::new("lmax"), ..order() }).await,
            Err(OrderError::NoVenue(_))
        ));
    }

    #[tokio::test]
    async fn new_leader_reconciles_open_orders() {
        let store = Arc::new(MemoryOrderStore::new());
        let mut o = order();
        o.cl_ord_id = "open1".into();
        store.insert(&OrderRecord::new("desk", "c1", o)).await.unwrap();
        let r = OrderRouter::new(store, "b");
        let (tx, mut rx) = mpsc::channel(8);
        let (ev_tx, _) = broadcast::channel(8);
        let (st_tx, st_rx) = watch::channel(status(Role::Follower, "standby"));
        r.attach("binance", tx, ev_tx.subscribe(), st_rx, None);
        st_tx.send(status(Role::Leader, "ready")).unwrap();
        let cmd = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv()).await.unwrap();
        assert!(matches!(cmd, Some(OrderCommand::Status { order, .. }) if order.cl_ord_id == "open1"));
    }
}
