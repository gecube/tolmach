//! Order tracking: one state per order, fed by execution reports.
//!
//! The tracker is deliberately small and synchronous: it owns no I/O and can be wrapped
//! by whatever persistence the platform chooses (memory for quotes-only, Postgres for
//! orders, see ARCHITECTURE.md).

use std::collections::HashMap;

use rust_decimal::Decimal;

use crate::order::{Execution, NewOrder, OrderStatus};

#[derive(Clone, Debug, PartialEq)]
pub struct TrackedOrder {
    pub order: NewOrder,
    pub status: OrderStatus,
    pub venue_order_id: Option<String>,
    pub cum_qty: Decimal,
    pub avg_px: Option<Decimal>,
    pub executions: Vec<Execution>,
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum OmsError {
    #[error("order {0} already exists")]
    Duplicate(String),
    #[error("unknown order {0}")]
    Unknown(String),
    #[error("order {id}: {from:?} -> {to:?} is not a valid transition")]
    Transition { id: String, from: OrderStatus, to: OrderStatus },
}

#[derive(Debug, Default)]
pub struct OrderTracker {
    orders: HashMap<String, TrackedOrder>,
}

impl OrderTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an order before it is sent. Idempotency lives here: the same id twice is
    /// an error, never a second order at the venue.
    pub fn submit(&mut self, order: NewOrder) -> Result<&TrackedOrder, OmsError> {
        let id = order.cl_ord_id.clone();
        if self.orders.contains_key(&id) {
            return Err(OmsError::Duplicate(id));
        }
        self.orders.insert(
            id.clone(),
            TrackedOrder {
                order,
                status: OrderStatus::PendingNew,
                venue_order_id: None,
                cum_qty: Decimal::ZERO,
                avg_px: None,
                executions: Vec::new(),
            },
        );
        Ok(&self.orders[&id])
    }

    /// Applies an execution report. Reports for a cancel request carry the cancel's id in
    /// `cl_ord_id` and the order's in `orig_cl_ord_id`; both shapes are accepted.
    pub fn apply(&mut self, e: Execution) -> Result<&TrackedOrder, OmsError> {
        let id = if self.orders.contains_key(&e.cl_ord_id) {
            e.cl_ord_id.clone()
        } else if let Some(orig) = e.orig_cl_ord_id.clone().filter(|o| self.orders.contains_key(o)) {
            orig
        } else {
            return Err(OmsError::Unknown(e.cl_ord_id));
        };
        let o = self.orders.get_mut(&id).unwrap();
        if o.status.is_terminal() && o.status != e.status {
            return Err(OmsError::Transition { id, from: o.status, to: e.status });
        }
        o.status = e.status;
        if let Some(v) = &e.order_id {
            o.venue_order_id = Some(v.clone());
        }
        if let Some(c) = e.cum_qty {
            o.cum_qty = c;
        }
        if e.avg_px.is_some() {
            o.avg_px = e.avg_px;
        }
        o.executions.push(e);
        Ok(o)
    }

    pub fn get(&self, cl_ord_id: &str) -> Option<&TrackedOrder> {
        self.orders.get(cl_ord_id)
    }

    pub fn open_orders(&self) -> impl Iterator<Item = &TrackedOrder> {
        self.orders.values().filter(|o| !o.status.is_terminal())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::order::{OrdType, Side, TimeInForce};
    use crate::{Symbol, VenueId};
    use rust_decimal::dec;

    fn order(id: &str) -> NewOrder {
        NewOrder {
            venue: VenueId::new("binance"),
            cl_ord_id: id.into(),
            symbol: Symbol::new("BTC/USDT"),
            side: Side::Buy,
            qty: dec!(0.001),
            ord_type: OrdType::Limit,
            price: Some(dec!(10000)),
            tif: TimeInForce::Gtc,
            account: None,
        }
    }

    fn exec(id: &str, orig: Option<&str>, status: OrderStatus) -> Execution {
        Execution {
            venue: VenueId::new("binance"),
            cl_ord_id: id.into(),
            orig_cl_ord_id: orig.map(Into::into),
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

    #[test]
    fn lifecycle_new_then_cancel_via_orig_id() {
        let mut t = OrderTracker::new();
        t.submit(order("t1")).unwrap();
        assert_eq!(t.submit(order("t1")).unwrap_err(), OmsError::Duplicate("t1".into()));
        t.apply(exec("t1", None, OrderStatus::New)).unwrap();
        let o = t.apply(exec("c1", Some("t1"), OrderStatus::Canceled)).unwrap();
        assert_eq!(o.status, OrderStatus::Canceled);
        assert_eq!(o.venue_order_id.as_deref(), Some("42"));
        assert_eq!(t.open_orders().count(), 0);
        assert!(matches!(t.apply(exec("t1", None, OrderStatus::New)), Err(OmsError::Transition { .. })));
    }
}
