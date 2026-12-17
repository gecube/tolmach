//! Market data events as adapters emit them.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::{InstrumentKey, Symbol};

/// One price level.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Level {
    pub price: Decimal,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<Decimal>,
    /// The smallest quantity the venue fills at this level (FIX MinQty, 110), when it says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_size: Option<Decimal>,
    /// The venue's reference for this quote (FIX QuoteEntryID, 299), when it gives one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote_ref: Option<String>,
    /// False when the venue marks this level indicative (QuoteCondition 276=B on some venues).
    #[serde(default = "yes", skip_serializing_if = "is_true")]
    pub tradable: bool,
}

fn yes() -> bool {
    true
}

fn is_true(b: &bool) -> bool {
    *b
}

impl Level {
    /// A tradable level with no venue extras.
    pub fn new(price: Decimal, size: Option<Decimal>) -> Self {
        Self { price, size, min_size: None, quote_ref: None, tradable: true }
    }
}

/// Top of book for one instrument on one venue, with the book's depth when the venue sends it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Quote {
    #[serde(flatten)]
    pub key: InstrumentKey,
    /// Best bid (also `bids[0]` when depth is present).
    pub bid: Option<Level>,
    /// Best ask (also `asks[0]` when depth is present).
    pub ask: Option<Level>,
    /// Bid levels, best first; empty when the venue sends only the top of book.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub bids: Vec<Level>,
    /// Ask levels, best first; empty when the venue sends only the top of book.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub asks: Vec<Level>,
    /// False when the venue marks the best prices as indicative or closed.
    pub tradable: bool,
    /// Venue time of the update (SendingTime or MDEntryTime), when the venue gives one.
    pub venue_time: Option<DateTime<Utc>>,
    /// When tolmach decoded it. `recv_time - venue_time` is the wire latency.
    pub recv_time: DateTime<Utc>,
}

impl Quote {
    /// A quote from full depth: best bid and ask are taken from the first levels.
    pub fn from_depth(
        key: InstrumentKey,
        bids: Vec<Level>,
        asks: Vec<Level>,
        tradable: bool,
        venue_time: Option<DateTime<Utc>>,
        recv_time: DateTime<Utc>,
    ) -> Self {
        Self {
            key,
            bid: bids.first().cloned(),
            ask: asks.first().cloned(),
            bids,
            asks,
            tradable,
            venue_time,
            recv_time,
        }
    }
}

/// What a market data adapter produces from one FIX message.
///
/// Not boxed: quotes are the hot path, and a box would cost an allocation per quote.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum MdEvent {
    /// New top of book.
    Quote(Quote),
    /// The venue refused a subscription.
    Rejected { req_id: String, symbol: Option<Symbol>, reason: String },
}
