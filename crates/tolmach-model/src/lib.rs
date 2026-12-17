//! Venue-neutral trading types: the bricks a trading platform is assembled from.
//!
//! Venue adapters translate FIX into these types and back; everything above the adapters
//! (fan-out, order tracking, risk, a gateway API) speaks only these types.

pub mod book;
pub mod md;
pub mod oms;
pub mod order;

pub use rust_decimal::Decimal;

use serde::{Deserialize, Serialize};
use std::fmt;

/// Canonical instrument name, the same on every venue: `EUR/USD`, `BTC/USDT`.
/// Venue adapters map it to their own symbology (LMAX SecurityID 4001, Binance `BTCUSDT`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Symbol(pub String);

impl Symbol {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Symbol {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

/// Which venue a piece of data came from (`lmax`, `binance`, ...).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct VenueId(pub String);

impl VenueId {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for VenueId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A (venue, symbol) pair: the unit of subscription and fan-out.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct InstrumentKey {
    pub venue: VenueId,
    pub symbol: Symbol,
}

impl InstrumentKey {
    pub fn new(venue: impl Into<String>, symbol: impl Into<String>) -> Self {
        Self { venue: VenueId(venue.into()), symbol: Symbol(symbol.into()) }
    }
}

impl fmt::Display for InstrumentKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.venue, self.symbol)
    }
}
