//! The venue plugin contract.
//!
//! A venue is a crate that implements [`Venue`]. It supplies three things:
//!
//! 1. **Session parts** ([`SessionParts`]): the [`SessionConfig`] (data quirks: reset
//!    policy, gap policy, settle window), the [`SessionHooks`] (code quirks: header
//!    fields, logon authentication, venue admin messages) and the trading [`Schedule`].
//! 2. **A market data adapter** ([`MarketDataAdapter`]): canonical symbols in, FIX
//!    MarketDataRequest out; FIX W/X/Y in, [`MdEvent`]s out.
//! 3. **An order adapter** ([`OrderAdapter`]): [`NewOrder`]/[`CancelOrder`] in, FIX out;
//!    execution reports in, [`OrderEvent`]s out.
//!
//! Nothing above this crate knows FIX dialects; nothing below it knows the platform.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

pub use tolmach_fix::Precision;
pub use tolmach_fix::{Message, OutMsg};
pub use tolmach_model::md::MdEvent;
pub use tolmach_model::order::{CancelOrder, NewOrder, OrderEvent};
pub use tolmach_model::{Symbol, VenueId};
pub use tolmach_session::{GapPolicy, Hint, LogonContext, Schedule, SessionConfig, SessionHooks};

pub mod util;

/// What a FIX session is for. Venues usually split them (LMAX, Binance).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Role {
    MarketData,
    Orders,
}

impl fmt::Display for Role {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Role::MarketData => "market-data",
            Role::Orders => "orders",
        })
    }
}

/// A secret value. Debug and Display never show it.
#[derive(Clone, PartialEq, Eq)]
pub struct Secret(String);

impl Secret {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(***)")
    }
}

/// One instrument as configured: the canonical symbol plus venue-specific fields
/// (`security_id` for LMAX, `venue_symbol` to override a derived name).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentSpec {
    pub symbol: Symbol,
    #[serde(flatten)]
    pub fields: BTreeMap<String, String>,
}

/// Everything a venue needs to build one session, resolved from configuration.
#[derive(Clone, Debug)]
pub struct SessionSettings {
    pub venue: VenueId,
    pub role: Role,
    pub sender_comp_id: String,
    pub target_comp_id: String,
    pub heartbeat: Option<Duration>,
    /// Credentials by name (`password`, `api_key`, `private_key_pem`…), loaded from files.
    pub credentials: BTreeMap<String, Secret>,
    /// Venue-specific knobs (`sender_sub_id`, `deliver_to_comp_id`, `depth`…).
    pub options: BTreeMap<String, String>,
    pub instruments: Vec<InstrumentSpec>,
}

impl SessionSettings {
    pub fn credential(&self, name: &str) -> Result<&Secret, VenueError> {
        self.credentials.get(name).ok_or_else(|| VenueError::Config(format!("missing credential `{name}`")))
    }
    pub fn option(&self, name: &str) -> Option<&str> {
        self.options.get(name).map(String::as_str)
    }
    pub fn option_or<T: FromStr>(&self, name: &str, default: T) -> Result<T, VenueError> {
        match self.option(name) {
            None => Ok(default),
            Some(v) => v.parse().map_err(|_| VenueError::Config(format!("option `{name}`: cannot parse `{v}`"))),
        }
    }
}

/// What the engine may assume about a venue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    /// Several sessions with these credentials may be logged on at once, so a standby
    /// replica can stay connected (hot-hot). Binance: yes. LMAX: one at a time.
    pub concurrent_sessions: bool,
    /// The venue honours ResendRequest.
    pub resend: bool,
}

/// How the gateway must shape the ClOrdIDs it issues for a venue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClOrdIdFormat {
    /// The longest id the venue accepts, from [`ClOrdIdFormat::MIN_LEN`] to 16.
    pub max_len: usize,
    /// Upper-case letters only.
    pub uppercase: bool,
}

impl ClOrdIdFormat {
    /// The shortest supported: 2 characters naming the replica and 9 of time, which last
    /// until 2038.
    pub const MIN_LEN: usize = 11;
}

impl Default for ClOrdIdFormat {
    fn default() -> Self {
        Self { max_len: 16, uppercase: false }
    }
}

pub struct SessionParts {
    pub config: SessionConfig,
    pub hooks: Arc<dyn SessionHooks>,
    pub schedule: Schedule,
    pub capabilities: Capabilities,
}

#[derive(Debug, thiserror::Error, Clone, PartialEq, Eq)]
pub enum VenueError {
    #[error("configuration: {0}")]
    Config(String),
    #[error("unknown instrument {0}")]
    UnknownInstrument(String),
    #[error("{0} is not supported by this venue")]
    Unsupported(&'static str),
    #[error("credentials: {0}")]
    Credentials(String),
    #[error("venue answered: {0}")]
    Remote(String),
}

/// Market data, venue side. One adapter per connection; `reset` on reconnect.
pub trait MarketDataAdapter: Send {
    /// Requests for these symbols. The adapter owns MDReqIDs.
    fn subscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError>;
    fn unsubscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError>;
    /// Requests that re-establish every current subscription, after the venue lost them
    /// (our GapFill covered them) or after a reconnect.
    fn resubscribe_all(&mut self) -> Result<Vec<OutMsg>, VenueError>;
    /// Decodes W/X/Y. Messages that are not market data return nothing.
    fn on_message(&mut self, msg: &Message, recv_time: DateTime<Utc>) -> Vec<MdEvent>;
    /// The connection is gone: forget books and request ids, keep the symbol list.
    fn reset(&mut self);
    fn symbols(&self) -> Vec<Symbol>;
}

/// Order entry, venue side.
pub trait OrderAdapter: Send {
    fn new_order(&mut self, o: &NewOrder, now: DateTime<Utc>) -> Result<OutMsg, VenueError>;
    fn cancel(&mut self, c: &CancelOrder, now: DateTime<Utc>) -> Result<OutMsg, VenueError>;
    /// OrderStatusRequest (35=H) for an order, used to reconcile after a failover. The venue
    /// answers with an ExecutionReport (ExecType I). Venues without it return `Unsupported`.
    fn status_request(&mut self, _o: &NewOrder, _venue_order_id: Option<&str>) -> Result<OutMsg, VenueError> {
        Err(VenueError::Unsupported("order status request"))
    }
    fn on_message(&mut self, msg: &Message) -> Option<OrderEvent>;
}

/// Asks a venue for an order's current state outside the FIX session (REST, drop copy), for
/// venues whose FIX API has no OrderStatusRequest. Used to reconcile after a failover.
#[async_trait::async_trait]
pub trait Reconciler: Send + Sync {
    /// The order as the venue knows it now, as an execution report; `None` if the venue does
    /// not know the order.
    async fn order_status(
        &self,
        order: &NewOrder,
        venue_order_id: Option<&str>,
    ) -> Result<Option<tolmach_model::order::Execution>, VenueError>;
}

/// A venue plugin.
pub trait Venue: Send + Sync {
    fn id(&self) -> &'static str;
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError>;
    fn market_data(&self, _s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        Err(VenueError::Unsupported("market data"))
    }
    fn orders(&self, _s: &SessionSettings) -> Result<Box<dyn OrderAdapter>, VenueError> {
        Err(VenueError::Unsupported("order entry"))
    }
    /// The ClOrdIDs this venue accepts. Default: 16 characters of `[0-9a-z]`.
    fn cl_ord_id_format(&self) -> ClOrdIdFormat {
        ClOrdIdFormat::default()
    }
    /// An out-of-band status source for reconciliation, if the venue has one and it is
    /// configured.
    fn reconciler(&self, _s: &SessionSettings) -> Result<Option<Arc<dyn Reconciler>>, VenueError> {
        Ok(None)
    }
}

/// Venues known to this build.
#[derive(Default, Clone)]
pub struct Registry {
    venues: BTreeMap<&'static str, Arc<dyn Venue>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn register(&mut self, v: Arc<dyn Venue>) -> &mut Self {
        self.venues.insert(v.id(), v);
        self
    }
    pub fn get(&self, id: &str) -> Option<Arc<dyn Venue>> {
        self.venues.get(id).cloned()
    }
    pub fn ids(&self) -> Vec<&'static str> {
        self.venues.keys().copied().collect()
    }
}

/// Parses a FIX decimal; `None` for empty or malformed values.
pub fn decimal(s: Option<&str>) -> Option<Decimal> {
    s.and_then(|v| Decimal::from_str(v).ok()).map(|d| d.normalize())
}
