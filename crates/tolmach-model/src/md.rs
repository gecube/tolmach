//! Market data events as adapters emit them.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{InstrumentKey, Symbol};

/// One price level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size: Option<Decimal>,
}

/// Top of book for one instrument on one venue.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Quote {
    #[serde(flatten)]
    pub key: InstrumentKey,
    pub bid: Option<Level>,
    pub ask: Option<Level>,
    /// False when the venue marks the price as indicative or closed (QuoteCondition 276=B on some venues).
    pub tradable: bool,
    /// Venue time of the update (SendingTime or MDEntryTime), when the venue gives one.
    pub venue_time: Option<DateTime<Utc>>,
    /// When tolmach decoded it. `recv_time - venue_time` is the wire latency.
    pub recv_time: DateTime<Utc>,
}

/// What a market data adapter produces from one FIX message.
#[derive(Clone, Debug, PartialEq)]
pub enum MdEvent {
    /// New top of book.
    Quote(Quote),
    /// The venue refused a subscription.
    Rejected { req_id: String, symbol: Option<Symbol>, reason: String },
}
