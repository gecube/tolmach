//! Orders and execution reports, venue-neutral.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{Symbol, VenueId};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OrdType {
    Market,
    Limit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum TimeInForce {
    Day,
    Gtc,
    Ioc,
    Fok,
}

/// A new order as the platform expresses it. `cl_ord_id` should be issued by the gateway,
/// not by its clients, so that clients sharing one venue session never collide.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NewOrder {
    pub venue: VenueId,
    pub cl_ord_id: String,
    pub symbol: Symbol,
    pub side: Side,
    pub qty: Decimal,
    pub ord_type: OrdType,
    pub price: Option<Decimal>,
    pub tif: TimeInForce,
    pub account: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CancelOrder {
    pub venue: VenueId,
    /// Id of this cancel request.
    pub cl_ord_id: String,
    /// Id of the order to cancel.
    pub orig_cl_ord_id: String,
    pub symbol: Symbol,
    pub side: Side,
    pub qty: Decimal,
    /// Venue order id, when known; some venues need it.
    pub order_id: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    PendingNew,
    New,
    PartiallyFilled,
    Filled,
    PendingCancel,
    Canceled,
    Rejected,
    Expired,
}

impl OrderStatus {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Canceled | Self::Rejected | Self::Expired)
    }

    /// FIX OrdStatus (39).
    pub fn from_fix(c: &str) -> Option<Self> {
        Some(match c {
            "A" => Self::PendingNew,
            "0" => Self::New,
            "1" => Self::PartiallyFilled,
            "2" => Self::Filled,
            "6" => Self::PendingCancel,
            "4" => Self::Canceled,
            "8" => Self::Rejected,
            "C" => Self::Expired,
            _ => return None,
        })
    }
}

/// An execution report, normalised.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Execution {
    pub venue: VenueId,
    pub cl_ord_id: String,
    pub orig_cl_ord_id: Option<String>,
    pub order_id: Option<String>,
    pub exec_id: Option<String>,
    pub status: OrderStatus,
    pub symbol: Option<Symbol>,
    pub side: Option<Side>,
    pub last_qty: Option<Decimal>,
    pub last_px: Option<Decimal>,
    pub cum_qty: Option<Decimal>,
    pub leaves_qty: Option<Decimal>,
    pub avg_px: Option<Decimal>,
    pub text: Option<String>,
    pub transact_time: Option<DateTime<Utc>>,
}

/// The venue refused to cancel (35=9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CancelReject {
    pub venue: VenueId,
    pub cl_ord_id: String,
    pub orig_cl_ord_id: Option<String>,
    pub text: Option<String>,
}

/// What an order-entry adapter produces from one FIX message.
#[derive(Clone, Debug, PartialEq)]
pub enum OrderEvent {
    Execution(Execution),
    CancelReject(CancelReject),
    /// A business reject (35=j) or venue-specific refusal tied to a request.
    Rejected {
        cl_ord_id: Option<String>,
        text: String,
    },
}
