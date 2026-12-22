//! Where orders live: in memory for a single process, Postgres (`tolmach-store-pg`) when
//! orders must survive a failover.
//!
//! The store is the source of truth for order state. Idempotency is enforced by the store
//! itself (`(owner, client_id)` is unique), so two replicas racing on the same client request
//! cannot both place it.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tolmach_model::order::{Execution, NewOrder, OrderStatus};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OrderRecord {
    pub owner: String,
    pub client_id: String,
    pub order: NewOrder,
    pub status: OrderStatus,
    pub venue_order_id: Option<String>,
    pub cum_qty: Decimal,
    pub avg_px: Option<Decimal>,
    pub text: Option<String>,
    pub updated_at: DateTime<Utc>,
}

impl OrderRecord {
    pub fn new(owner: &str, client_id: &str, order: NewOrder) -> Self {
        Self {
            owner: owner.into(),
            client_id: client_id.into(),
            order,
            status: OrderStatus::PendingNew,
            venue_order_id: None,
            cum_qty: Decimal::ZERO,
            avg_px: None,
            text: None,
            updated_at: Utc::now(),
        }
    }

    pub fn is_open(&self) -> bool {
        !self.status.is_terminal()
    }

    /// Applies an execution report. Returns false (and changes nothing) for reports that
    /// would move a final order to another state, or that report less filled than we know
    /// while the order is still live: late or duplicated reports, which venues do send around
    /// reconnects. A report that ends the order (cancelled, expired, ...) applies even if it
    /// reports less filled (some venues send CumQty=0 on the final report); the filled
    /// quantity never goes down.
    pub fn apply(&mut self, e: &Execution) -> bool {
        if self.status.is_terminal() && e.status != self.status {
            return false;
        }
        if let Some(c) = e.cum_qty {
            if c < self.cum_qty && !e.status.is_terminal() {
                return false;
            }
            self.cum_qty = self.cum_qty.max(c);
        }
        self.status = e.status;
        if e.order_id.as_deref().is_some_and(|o| !o.is_empty() && o != "0") {
            self.venue_order_id = e.order_id.clone();
        }
        if e.avg_px.is_some() {
            self.avg_px = e.avg_px;
        }
        if e.text.is_some() {
            self.text = e.text.clone();
        }
        self.updated_at = Utc::now();
        true
    }
}

/// What [`OrderStore::apply`] did with an execution report.
#[derive(Clone, Debug, PartialEq)]
pub struct Applied {
    /// The order afterwards.
    pub record: OrderRecord,
    /// The order already had a report with this ExecID: a venue's replay (PossDup) after a
    /// failover or a reconnect. Nothing changed, and nothing is to be published again.
    pub repeat: bool,
}

/// The ExecID that identifies a report, if it does: venues send 0 (or nothing) on status
/// answers, which are not unique.
pub fn exec_key(e: &Execution) -> Option<&str> {
    e.exec_id.as_deref().filter(|x| !x.is_empty() && *x != "0")
}

#[derive(Debug, PartialEq)]
pub enum Inserted {
    New,
    /// `(owner, client_id)` already exists: nothing was written.
    Existing(Box<OrderRecord>),
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("order store: {0}")]
    Backend(String),
}

#[async_trait]
pub trait OrderStore: Send + Sync {
    /// Records a new order unless `(owner, client_id)` exists.
    async fn insert(&self, rec: &OrderRecord) -> Result<Inserted, StoreError>;
    /// Remembers that `cancel_id` is a cancel request for `orig_cl_ord_id`.
    async fn add_cancel(&self, cancel_id: &str, orig_cl_ord_id: &str) -> Result<(), StoreError>;
    /// Applies an execution report to the order it belongs to (by ClOrdID, a cancel's id, or
    /// OrigClOrdID). Returns the order afterwards, or `None` if no order matches. A report
    /// whose ExecID ([`exec_key`]) the order already has is not applied again
    /// ([`Applied::repeat`]).
    async fn apply(&self, e: &Execution) -> Result<Option<Applied>, StoreError>;
    /// Sets a status directly (a venue reject without an execution report).
    async fn mark(
        &self,
        cl_ord_id: &str,
        status: OrderStatus,
        text: Option<&str>,
    ) -> Result<Option<OrderRecord>, StoreError>;
    async fn by_client(&self, owner: &str, client_id: &str) -> Result<Option<OrderRecord>, StoreError>;
    /// By ClOrdID; a cancel request's id resolves to the order it cancels.
    async fn by_cl_ord_id(&self, id: &str) -> Result<Option<OrderRecord>, StoreError>;
    async fn list(&self, owner: &str) -> Result<Vec<OrderRecord>, StoreError>;
    /// Every owner's orders: for a token that may see all of them (`see_orders = ["*"]`).
    async fn list_all(&self) -> Result<Vec<OrderRecord>, StoreError>;
    /// Orders not yet final on `venue`: what a new leader reconciles.
    async fn open(&self, venue: &str) -> Result<Vec<OrderRecord>, StoreError>;
}

#[derive(Default)]
struct Mem {
    orders: HashMap<String, OrderRecord>,
    by_client: HashMap<(String, String), String>,
    cancels: HashMap<String, String>,
    /// (order, ExecID) of every report applied.
    execs: std::collections::HashSet<(String, String)>,
}

impl Mem {
    fn resolve(&self, id: &str) -> Option<String> {
        if self.orders.contains_key(id) { Some(id.to_string()) } else { self.cancels.get(id).cloned() }
    }
}

/// In-process store: idempotency and state for one replica's lifetime.
#[derive(Default)]
pub struct MemoryOrderStore {
    m: Mutex<Mem>,
}

impl MemoryOrderStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl OrderStore for MemoryOrderStore {
    async fn insert(&self, rec: &OrderRecord) -> Result<Inserted, StoreError> {
        let mut m = self.m.lock().unwrap();
        let key = (rec.owner.clone(), rec.client_id.clone());
        if let Some(id) = m.by_client.get(&key) {
            return Ok(Inserted::Existing(Box::new(m.orders[id].clone())));
        }
        m.by_client.insert(key, rec.order.cl_ord_id.clone());
        m.orders.insert(rec.order.cl_ord_id.clone(), rec.clone());
        Ok(Inserted::New)
    }

    async fn add_cancel(&self, cancel_id: &str, orig: &str) -> Result<(), StoreError> {
        self.m.lock().unwrap().cancels.insert(cancel_id.into(), orig.into());
        Ok(())
    }

    async fn apply(&self, e: &Execution) -> Result<Option<Applied>, StoreError> {
        let mut m = self.m.lock().unwrap();
        let id = m.resolve(&e.cl_ord_id).or_else(|| e.orig_cl_ord_id.as_deref().and_then(|o| m.resolve(o)));
        let Some(id) = id else { return Ok(None) };
        if let Some(x) = exec_key(e)
            && !m.execs.insert((id.clone(), x.to_string()))
        {
            return Ok(Some(Applied { record: m.orders[&id].clone(), repeat: true }));
        }
        let rec = m.orders.get_mut(&id).unwrap();
        rec.apply(e);
        Ok(Some(Applied { record: rec.clone(), repeat: false }))
    }

    async fn mark(&self, id: &str, status: OrderStatus, text: Option<&str>) -> Result<Option<OrderRecord>, StoreError> {
        let mut m = self.m.lock().unwrap();
        let Some(id) = m.resolve(id) else { return Ok(None) };
        let rec = m.orders.get_mut(&id).unwrap();
        if !rec.status.is_terminal() {
            rec.status = status;
            rec.text = text.map(str::to_string);
            rec.updated_at = Utc::now();
        }
        Ok(Some(rec.clone()))
    }

    async fn by_client(&self, owner: &str, client_id: &str) -> Result<Option<OrderRecord>, StoreError> {
        let m = self.m.lock().unwrap();
        Ok(m.by_client.get(&(owner.into(), client_id.into())).map(|id| m.orders[id].clone()))
    }

    async fn by_cl_ord_id(&self, id: &str) -> Result<Option<OrderRecord>, StoreError> {
        let m = self.m.lock().unwrap();
        Ok(m.resolve(id).map(|id| m.orders[&id].clone()))
    }

    async fn list(&self, owner: &str) -> Result<Vec<OrderRecord>, StoreError> {
        let m = self.m.lock().unwrap();
        let mut v: Vec<_> = m.orders.values().filter(|r| r.owner == owner).cloned().collect();
        v.sort_by(|a, b| a.order.cl_ord_id.cmp(&b.order.cl_ord_id));
        Ok(v)
    }

    async fn list_all(&self) -> Result<Vec<OrderRecord>, StoreError> {
        let m = self.m.lock().unwrap();
        let mut v: Vec<_> = m.orders.values().cloned().collect();
        v.sort_by(|a, b| a.order.cl_ord_id.cmp(&b.order.cl_ord_id));
        Ok(v)
    }

    async fn open(&self, venue: &str) -> Result<Vec<OrderRecord>, StoreError> {
        let m = self.m.lock().unwrap();
        Ok(m.orders.values().filter(|r| r.order.venue.as_str() == venue && r.is_open()).cloned().collect())
    }
}

/// Behaviour every [`OrderStore`] must have. Backends run it in their own tests.
#[doc(hidden)]
pub mod conformance {
    use super::*;
    use tolmach_model::order::{OrdType, Side, TimeInForce};
    use tolmach_model::{Symbol, VenueId};

    pub fn order(id: &str, venue: &str) -> NewOrder {
        NewOrder {
            venue: VenueId::new(venue),
            cl_ord_id: id.into(),
            symbol: Symbol::new("BTC/USDT"),
            side: Side::Buy,
            qty: Decimal::new(1, 3),
            ord_type: OrdType::Limit,
            price: Some(Decimal::new(300005, 1)),
            tif: TimeInForce::Gtc,
            account: None,
        }
    }

    pub fn exec(id: &str, orig: Option<&str>, status: OrderStatus, cum: i64) -> Execution {
        Execution {
            venue: VenueId::new("v"),
            cl_ord_id: id.into(),
            orig_cl_ord_id: orig.map(Into::into),
            order_id: Some("V-1".into()),
            exec_id: Some(format!("{id}-{cum}")),
            status,
            symbol: None,
            side: None,
            last_qty: None,
            last_px: None,
            cum_qty: Some(Decimal::new(cum, 4)),
            leaves_qty: None,
            avg_px: (cum > 0).then(|| Decimal::new(300005, 1)),
            text: None,
            transact_time: None,
            settl_date: None,
            trade_date: None,
        }
    }

    /// `prefix` keeps runs against a shared database apart.
    pub async fn run(s: &dyn OrderStore, prefix: &str) {
        let id = |x: &str| format!("{prefix}{x}");
        let owner = format!("{prefix}desk");
        let venue = format!("{prefix}venue");
        let r = OrderRecord::new(&owner, "c1", order(&id("A"), &venue));
        assert_eq!(s.insert(&r).await.unwrap(), Inserted::New);
        // Idempotency: same owner and client id, different ClOrdID.
        let again = OrderRecord::new(&owner, "c1", order(&id("B"), &venue));
        match s.insert(&again).await.unwrap() {
            Inserted::Existing(e) => assert_eq!(e.order.cl_ord_id, id("A")),
            Inserted::New => panic!("duplicate client id accepted"),
        }
        assert!(s.by_cl_ord_id(&id("B")).await.unwrap().is_none(), "nothing written for the duplicate");
        // Another owner may reuse the client id.
        assert_eq!(
            s.insert(&OrderRecord::new(&id("other"), "c1", order(&id("C"), &venue))).await.unwrap(),
            Inserted::New
        );

        let after = s.apply(&exec(&id("A"), None, OrderStatus::New, 0)).await.unwrap().unwrap().record;
        assert_eq!((after.status, after.venue_order_id.as_deref()), (OrderStatus::New, Some("V-1")));
        let after = s.apply(&exec(&id("A"), None, OrderStatus::PartiallyFilled, 4)).await.unwrap().unwrap().record;
        assert_eq!((after.status, after.cum_qty), (OrderStatus::PartiallyFilled, Decimal::new(4, 4)));
        assert_eq!(after.avg_px, Some(Decimal::new(300005, 1)), "decimals survive the round trip");
        // A late report with less filled must not move state backwards.
        let after = s.apply(&exec(&id("A"), None, OrderStatus::New, 0)).await.unwrap().unwrap().record;
        assert_eq!(after.status, OrderStatus::PartiallyFilled);

        // The same report again (a replay after a failover): not applied, flagged.
        let again = s.apply(&exec(&id("A"), None, OrderStatus::PartiallyFilled, 4)).await.unwrap().unwrap();
        assert!(again.repeat, "a report with an ExecID the order has is a repeat");
        assert_eq!((again.record.status, again.record.cum_qty), (OrderStatus::PartiallyFilled, Decimal::new(4, 4)));
        // ExecID 0 (status answers) is never a repeat.
        let mut status = exec(&id("A"), None, OrderStatus::PartiallyFilled, 4);
        status.exec_id = Some("0".into());
        assert!(!s.apply(&status).await.unwrap().unwrap().repeat);
        assert!(!s.apply(&status).await.unwrap().unwrap().repeat);

        assert_eq!(s.open(&venue).await.unwrap().len(), 2);
        // Cancel: the report carries the cancel's id and the original id.
        s.add_cancel(&id("X"), &id("A")).await.unwrap();
        assert_eq!(s.by_cl_ord_id(&id("X")).await.unwrap().unwrap().order.cl_ord_id, id("A"));
        let after = s.apply(&exec(&id("X"), Some(&id("A")), OrderStatus::Canceled, 4)).await.unwrap().unwrap().record;
        assert_eq!(after.status, OrderStatus::Canceled);
        let after = s.apply(&exec(&id("A"), None, OrderStatus::PartiallyFilled, 4)).await.unwrap().unwrap().record;
        assert_eq!(after.status, OrderStatus::Canceled, "final stays final");
        // A final report with CumQty 0 after a partial fill still ends the order, and the
        // filled quantity stays.
        assert_eq!(
            s.insert(&OrderRecord::new(&id("late"), "c9", order(&id("P"), &venue))).await.unwrap(),
            Inserted::New
        );
        s.apply(&exec(&id("P"), None, OrderStatus::PartiallyFilled, 4)).await.unwrap();
        let after = s.apply(&exec(&id("P"), None, OrderStatus::Expired, 0)).await.unwrap().unwrap().record;
        assert_eq!((after.status, after.cum_qty), (OrderStatus::Expired, Decimal::new(4, 4)));
        assert_eq!(s.open(&venue).await.unwrap().len(), 1);

        let rej = s.mark(&id("C"), OrderStatus::Rejected, Some("OUTSIDE_ALLOWED_PRICE_RANGE")).await.unwrap().unwrap();
        assert_eq!((rej.status, rej.text.as_deref()), (OrderStatus::Rejected, Some("OUTSIDE_ALLOWED_PRICE_RANGE")));
        assert!(s.apply(&exec(&id("nope"), None, OrderStatus::New, 0)).await.unwrap().is_none());
        assert_eq!(s.list(&owner).await.unwrap().len(), 1);
        let all: Vec<_> =
            s.list_all().await.unwrap().into_iter().filter(|r| r.owner.starts_with(prefix)).map(|r| r.owner).collect();
        assert_eq!(all.len(), 3, "every owner's orders: {all:?}");
        assert!(all.contains(&owner) && all.contains(&id("other")) && all.contains(&id("late")));
        assert_eq!(s.by_client(&owner, "c1").await.unwrap().unwrap().order.cl_ord_id, id("A"));
        assert!(s.open(&venue).await.unwrap().is_empty());
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn memory_store_conforms() {
        super::conformance::run(&super::MemoryOrderStore::new(), "").await;
    }
}
