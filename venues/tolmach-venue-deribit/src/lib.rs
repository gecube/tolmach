//! Deribit FIX (`fix-test.deribit.com` and `fix.deribit.com`, ports 9881 plain and 9883 TLS):
//! market data only.
//!
//! Quirks handled here:
//! * Logon is signed: RawData (96) is `<timestamp ms>.<base64 nonce>` (the timestamp strictly
//!   increasing, the nonce 32 random bytes), Password (554) is
//!   `base64(sha256(RawData ++ client_secret))`, Username (553) is the API key's Client ID.
//! * TargetCompID is the constant `DERIBITSERVER`; SenderCompID is any client name.
//! * Instruments are Deribit's own names (`BTC-PERPETUAL`, `ETH-27DEC24`); a canonical spot
//!   pair with a slash maps to Deribit's underscore (`BTC/USDC` is `BTC_USDC`).
//! * Subscriptions: with `depth` 1, 10 or 20 (default 1) every update is a full refresh (35=W)
//!   of that many levels; with option `incremental = "true"` the venue sends the whole book once
//!   (W) and then edits it (35=X). These are the only two combinations Deribit accepts.
//! * MDEntryDate (272) is a full UTCTimestamp here, not a date; book entries usually omit it,
//!   so venue time falls back to SendingTime.
//! * Crypto trades around the clock: no schedule.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use base64::Engine as _;
use chrono::{DateTime, Utc};
use sha2::{Digest, Sha256};
use tolmach_fix::{Message, OutMsg, tags};
use tolmach_model::book::Book;
use tolmach_model::md::MdEvent;
use tolmach_model::{Symbol, VenueId};
use tolmach_session::{GapPolicy, LogonContext, Precision, Schedule, SessionConfig, SessionHooks};
use tolmach_venue::util::{self, ReqIds};
use tolmach_venue::{Capabilities, MarketDataAdapter, Secret, SessionParts, SessionSettings, Venue, VenueError};

/// Deribit's TargetCompID.
pub const TARGET_COMP_ID: &str = "DERIBITSERVER";

/// The market depths Deribit serves as full refreshes.
const FULL_REFRESH_DEPTHS: [u32; 3] = [1, 10, 20];

pub struct Deribit;

impl Deribit {
    pub fn arc() -> Arc<dyn Venue> {
        Arc::new(Self)
    }
}

/// Canonical symbol to Deribit's instrument name: a configured `venue_symbol`, else the symbol
/// with `/` as `_`. Deribit names are upper-case letters, digits, `-` and `_`; anything else is
/// refused here rather than sent and rejected.
fn wire_symbol(map: &BTreeMap<Symbol, String>, s: &Symbol) -> Result<String, VenueError> {
    let wire = map.get(s).cloned().unwrap_or_else(|| s.as_str().replace('/', "_"));
    let ok = !wire.is_empty()
        && wire.bytes().all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'-' || b == b'_');
    if ok { Ok(wire) } else { Err(VenueError::UnknownInstrument(s.to_string())) }
}

fn symbol_map(s: &SessionSettings) -> BTreeMap<Symbol, String> {
    s.instruments.iter().filter_map(|i| i.fields.get("venue_symbol").map(|w| (i.symbol.clone(), w.clone()))).collect()
}

impl Venue for Deribit {
    fn id(&self) -> &'static str {
        "deribit"
    }

    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let client_id = s.credential("client_id")?.clone();
        let client_secret = s.credential("client_secret")?.clone();
        let mut config = SessionConfig::new("FIX.4.4", &s.sender_comp_id, &s.target_comp_id);
        config.heartbeat = s.heartbeat.unwrap_or(Duration::from_secs(30));
        // MsgSeqNum "starts with 1" on every connection.
        config.reset_on_logon = s.option_or("reset_on_logon", true)?;
        config.gap_policy = GapPolicy::RequestResend;
        config.timestamp_precision = Precision::Millis;
        Ok(SessionParts {
            config,
            hooks: Arc::new(DeribitHooks { client_id, client_secret, last_ms: AtomicU64::new(0) }),
            schedule: Schedule::always(),
            capabilities: Capabilities { concurrent_sessions: true, resend: true },
        })
    }

    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        let incremental = s.option_or("incremental", false)?;
        let depth = s.option_or("depth", 1u32)?;
        if !incremental && !FULL_REFRESH_DEPTHS.contains(&depth) {
            return Err(VenueError::Config(format!("option `depth`: Deribit serves 1, 10 or 20 levels, not {depth}")));
        }
        let symbols = symbol_map(s);
        Ok(Box::new(DeribitMd {
            venue: s.venue.clone(),
            depth,
            incremental,
            by_wire: symbols.iter().map(|(k, v)| (v.clone(), k.clone())).collect(),
            symbols,
            subscribed: Vec::new(),
            req: ReqIds::new("dr"),
            books: BTreeMap::new(),
        }))
    }
}

struct DeribitHooks {
    client_id: Secret,
    client_secret: Secret,
    /// The last RawData timestamp: Deribit wants it strictly increasing.
    last_ms: AtomicU64,
}

impl DeribitHooks {
    /// Milliseconds now, or one past the previous Logon's if the clock has not moved on.
    fn next_timestamp(&self) -> u64 {
        let now = u64::try_from(Utc::now().timestamp_millis()).unwrap_or_default();
        let prev = self.last_ms.fetch_max(now, Ordering::AcqRel);
        if now > prev { now } else { self.last_ms.fetch_add(1, Ordering::AcqRel) + 1 }
    }
}

/// `<timestamp>.<base64 nonce>`, the RawData (96) of a Logon.
pub fn raw_data(timestamp_ms: u64, nonce: &[u8]) -> String {
    format!("{timestamp_ms}.{}", base64::engine::general_purpose::STANDARD.encode(nonce))
}

/// The Logon Password (554): `base64(sha256(raw_data ++ client_secret))`.
pub fn password(raw_data: &str, client_secret: &str) -> String {
    let mut h = Sha256::new();
    h.update(raw_data.as_bytes());
    h.update(client_secret.as_bytes());
    base64::engine::general_purpose::STANDARD.encode(h.finalize())
}

impl SessionHooks for DeribitHooks {
    fn decorate_logon(&self, logon: &mut OutMsg, _: &LogonContext<'_>) -> Result<(), String> {
        let mut nonce = [0u8; 32];
        getrandom::fill(&mut nonce).map_err(|e| format!("OS randomness: {e}"))?;
        let raw = raw_data(self.next_timestamp(), &nonce);
        let pw = password(&raw, self.client_secret.expose());
        logon
            .push(tags::RAW_DATA_LENGTH, raw.len())
            .push(tags::RAW_DATA, raw)
            .push(tags::USERNAME, self.client_id.expose())
            .push(tags::PASSWORD, pw);
        Ok(())
    }
}

pub struct DeribitMd {
    venue: VenueId,
    depth: u32,
    incremental: bool,
    symbols: BTreeMap<Symbol, String>,
    by_wire: BTreeMap<String, Symbol>,
    subscribed: Vec<Symbol>,
    req: ReqIds,
    books: BTreeMap<Symbol, Book>,
}

impl DeribitMd {
    fn request(&self, id: &str, wire: &str, subscribe: bool) -> OutMsg {
        // Deribit accepts exactly two subscriptions: incremental over the whole book, or full
        // refreshes of 1, 10 or 20 levels.
        let (update_type, depth) = if self.incremental { (1, 0) } else { (0, self.depth) };
        OutMsg::new("V")
            .with(tags::MD_REQ_ID, id)
            .with(tags::SUBSCRIPTION_REQUEST_TYPE, if subscribe { 1 } else { 2 })
            .with(tags::MARKET_DEPTH, depth)
            .with(tags::MD_UPDATE_TYPE, update_type)
            .with(tags::NO_MD_ENTRY_TYPES, 2)
            .with(tags::MD_ENTRY_TYPE, 0)
            .with(tags::MD_ENTRY_TYPE, 1)
            .with(tags::NO_RELATED_SYM, 1)
            .with(tags::SYMBOL, wire)
    }

    fn symbol_of(&self, msg: &Message) -> Option<Symbol> {
        msg.get(tags::SYMBOL)
            .and_then(|w| self.by_wire.get(w).cloned())
            .or_else(|| msg.get(tags::MD_REQ_ID).and_then(|r| self.req.symbol(r).cloned()))
    }
}

impl MarketDataAdapter for DeribitMd {
    fn subscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        // Validate them all first, so a bad symbol leaves no half-made subscription.
        let wires = symbols.iter().map(|s| wire_symbol(&self.symbols, s)).collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::new();
        for (s, wire) in symbols.iter().zip(wires) {
            self.by_wire.entry(wire.clone()).or_insert_with(|| s.clone());
            let id = self.req.issue(s);
            out.push(self.request(&id, &wire, true));
            if !self.subscribed.contains(s) {
                self.subscribed.push(s.clone());
            }
        }
        Ok(out)
    }

    fn unsubscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        let mut out = Vec::new();
        for s in symbols {
            if let (Some(id), Ok(wire)) = (self.req.remove(s), wire_symbol(&self.symbols, s)) {
                out.push(self.request(&id, &wire, false));
            }
            self.subscribed.retain(|x| x != s);
            self.books.remove(s);
        }
        Ok(out)
    }

    fn resubscribe_all(&mut self) -> Result<Vec<OutMsg>, VenueError> {
        let all = self.subscribed.clone();
        self.subscribe(&all)
    }

    fn on_message(&mut self, msg: &Message, recv_time: DateTime<Utc>) -> Vec<MdEvent> {
        match msg.msg_type() {
            "W" | "X" => {}
            "Y" => return vec![util::md_reject(msg, &self.req)],
            _ => return Vec::new(),
        }
        let Some(symbol) = self.symbol_of(msg) else { return Vec::new() };
        let entries = util::md_entries(msg);
        // 272 is a full timestamp on Deribit, which the shared reader (a date) does not take.
        let venue_time = msg
            .groups(
                tags::NO_MD_ENTRIES,
                if msg.msg_type() == "X" { tags::MD_UPDATE_ACTION } else { tags::MD_ENTRY_TYPE },
            )
            .iter()
            .filter_map(|g| g.get(tags::MD_ENTRY_DATE).and_then(tolmach_fix::parse_utc_timestamp))
            .max()
            .or_else(|| msg.get(tags::SENDING_TIME).and_then(tolmach_fix::parse_utc_timestamp));
        let book = self.books.entry(symbol.clone()).or_default();
        util::apply_entries(book, msg.msg_type(), &entries);
        let depth = if self.incremental { 1 } else { self.depth as usize };
        vec![MdEvent::Quote(util::quote_from_book(&self.venue, &symbol, book, depth, true, venue_time, recv_time))]
    }

    fn reset(&mut self) {
        self.req.clear();
        self.books.clear();
    }

    fn symbols(&self) -> Vec<Symbol> {
        self.subscribed.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;
    use tolmach_fix::message_from_pipes;
    use tolmach_venue::{InstrumentSpec, Role};

    fn settings(options: &[(&str, &str)]) -> SessionSettings {
        SessionSettings {
            venue: VenueId::new("deribit"),
            role: Role::MarketData,
            sender_comp_id: "tolmach-md".into(),
            target_comp_id: TARGET_COMP_ID.into(),
            heartbeat: None,
            credentials: [
                ("client_id".to_string(), Secret::new("example-client-id")),
                ("client_secret".to_string(), Secret::new("example-client-secret")),
            ]
            .into(),
            options: options.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect(),
            instruments: vec![InstrumentSpec {
                symbol: Symbol::new("BTC/USDC"),
                fields: [("venue_symbol".to_string(), "BTC_USDC".to_string())].into(),
            }],
        }
    }

    fn quote(events: &[MdEvent]) -> &tolmach_model::md::Quote {
        match events {
            [MdEvent::Quote(q)] => q,
            other => panic!("{other:?}"),
        }
    }

    /// The expected value is computed outside this code:
    /// `printf '%s%s' "$raw" "$secret" | openssl dgst -sha256 -binary | base64`.
    #[test]
    fn password_is_base64_sha256_of_raw_data_and_secret() {
        let raw = raw_data(1734430000000, b"nonce-nonce-nonce-nonce-nonce-nonce");
        assert_eq!(raw, "1734430000000.bm9uY2Utbm9uY2Utbm9uY2Utbm9uY2Utbm9uY2Utbm9uY2U=");
        assert_eq!(password(&raw, "example-client-secret"), "JfS+oQy4rgiGIVN3OhC5In2/Q/qK5m/kKnMwNJ+youg=");
    }

    #[test]
    fn logon_carries_a_fresh_signed_raw_data() {
        let parts = Deribit.session(&settings(&[])).unwrap();
        assert!(parts.config.reset_on_logon);
        assert_eq!(parts.schedule, Schedule::always());
        let ctx = LogonContext {
            begin_string: "FIX.4.4",
            msg_seq_num: 1,
            sending_time: "",
            sender_comp_id: "tolmach-md",
            target_comp_id: TARGET_COMP_ID,
        };
        let mut a = OutMsg::new("A");
        parts.hooks.decorate_logon(&mut a, &ctx).unwrap();
        let raw = a.get(96).unwrap().to_string();
        assert_eq!(a.get(95), Some(raw.len().to_string().as_str()));
        assert_eq!(a.get(553), Some("example-client-id"));
        assert_eq!(a.get(554), Some(password(&raw, "example-client-secret").as_str()));
        let (ts, nonce) = raw.split_once('.').unwrap();
        assert_eq!(base64::engine::general_purpose::STANDARD.decode(nonce).unwrap().len(), 32);
        // A second Logon in the same millisecond still gets a larger timestamp.
        let mut b = OutMsg::new("A");
        parts.hooks.decorate_logon(&mut b, &ctx).unwrap();
        let (ts2, nonce2) = b.get(96).unwrap().split_once('.').unwrap();
        assert!(ts2.parse::<u64>().unwrap() > ts.parse::<u64>().unwrap());
        assert_ne!(nonce, nonce2);
    }

    #[test]
    fn subscription_request_bytes() {
        let mut md = Deribit.market_data(&settings(&[])).unwrap();
        let v = md.subscribe(&[Symbol::new("BTC-PERPETUAL")]).unwrap();
        assert_eq!(v.len(), 1);
        let fields: Vec<(u32, String)> =
            v[0].fields.iter().map(|(t, v)| (*t, String::from_utf8_lossy(v).into())).collect();
        let want: Vec<(u32, String)> = [
            (262, "dr1"),
            (263, "1"),
            (264, "1"),
            (265, "0"),
            (267, "2"),
            (269, "0"),
            (269, "1"),
            (146, "1"),
            (55, "BTC-PERPETUAL"),
        ]
        .iter()
        .map(|(t, v)| (*t, v.to_string()))
        .collect();
        assert_eq!(fields, want);
        // The configured spot name, and an unsubscribe.
        let v = md.subscribe(&[Symbol::new("BTC/USDC")]).unwrap();
        assert_eq!(v[0].get(55), Some("BTC_USDC"));
        let u = md.unsubscribe(&[Symbol::new("BTC-PERPETUAL")]).unwrap();
        assert_eq!((u[0].get(262), u[0].get(263)), (Some("dr1"), Some("2")));
    }

    #[test]
    fn incremental_subscription_and_bad_depth() {
        let mut md = Deribit.market_data(&settings(&[("incremental", "true")])).unwrap();
        let v = md.subscribe(&[Symbol::new("ETH-PERPETUAL")]).unwrap();
        assert_eq!((v[0].get(264), v[0].get(265)), (Some("0"), Some("1")));
        assert!(matches!(Deribit.market_data(&settings(&[("depth", "5")])), Err(VenueError::Config(_))));
    }

    #[test]
    fn unknown_symbols_are_refused_before_anything_is_sent() {
        let mut md = Deribit.market_data(&settings(&[])).unwrap();
        for bad in ["btc-perpetual", "BTC PERPETUAL", "BTC.PERP", ""] {
            assert!(
                matches!(
                    md.subscribe(&[Symbol::new("ETH-PERPETUAL"), Symbol::new(bad)]),
                    Err(VenueError::UnknownInstrument(_))
                ),
                "{bad:?}"
            );
        }
        assert!(md.symbols().is_empty(), "nothing half-subscribed");
    }

    /// A full refresh of one level, as Deribit sends for MDUpdateType 0 (fields as in the
    /// MarketDataSnapshotFullRefresh reference; custom tags included).
    #[test]
    fn decodes_a_full_refresh() {
        let mut md = Deribit.market_data(&settings(&[])).unwrap();
        md.subscribe(&[Symbol::new("BTC-PERPETUAL")]).unwrap();
        let w = message_from_pipes(
            "8=FIX.4.4|35=W|49=DERIBITSERVER|56=tolmach-md|34=2|52=20261217-10:00:00.250|55=BTC-PERPETUAL|262=dr1|231=10|100087=1234.5|100090=45010.25|746=987654|100092=0.0001|100093=0.0002|268=2|269=0|270=45010.5|271=12000|269=1|270=45011|271=3500|",
        );
        let q = quote(&md.on_message(&w, Utc::now())).clone();
        assert_eq!(q.key.symbol, Symbol::new("BTC-PERPETUAL"));
        assert_eq!((q.bid.as_ref().unwrap().price, q.bid.as_ref().unwrap().size), (dec!(45010.5), Some(dec!(12000))));
        assert_eq!((q.ask.as_ref().unwrap().price, q.ask.as_ref().unwrap().size), (dec!(45011), Some(dec!(3500))));
        assert_eq!(q.venue_time.unwrap().to_rfc3339(), "2026-12-17T10:00:00.250+00:00", "SendingTime");
        // The next full refresh replaces the book.
        let w2 = message_from_pipes(
            "8=FIX.4.4|35=W|49=DERIBITSERVER|56=tolmach-md|34=3|52=20261217-10:00:01.000|55=BTC-PERPETUAL|262=dr1|268=2|269=0|270=45009|271=100|269=1|270=45012|271=200|",
        );
        let q = quote(&md.on_message(&w2, Utc::now())).clone();
        assert_eq!((q.bid.unwrap().price, q.ask.unwrap().price), (dec!(45009), dec!(45012)));
    }

    /// The incremental flow: one W with the book, then X edits (MDUpdateAction first in each
    /// entry, as in the MarketDataIncrementalRefresh reference).
    #[test]
    fn decodes_a_snapshot_then_increments() {
        let mut md = Deribit.market_data(&settings(&[("incremental", "true")])).unwrap();
        md.subscribe(&[Symbol::new("ETH-PERPETUAL")]).unwrap();
        let w = message_from_pipes(
            "8=FIX.4.4|35=W|49=DERIBITSERVER|56=tolmach-md|34=2|52=20261217-10:00:00.000|55=ETH-PERPETUAL|262=dr1|268=4|269=0|270=1500|271=10|269=0|270=1499.5|271=20|269=1|270=1500.5|271=5|269=1|270=1501|271=7|",
        );
        let q = quote(&md.on_message(&w, Utc::now())).clone();
        assert_eq!((q.bid.unwrap().price, q.ask.unwrap().price), (dec!(1500), dec!(1500.5)));
        let x = message_from_pipes(
            "8=FIX.4.4|35=X|49=DERIBITSERVER|56=tolmach-md|34=3|52=20261217-10:00:00.500|55=ETH-PERPETUAL|268=2|279=2|269=0|270=1500|271=0|279=0|269=1|270=1500.25|271=3|",
        );
        let q = quote(&md.on_message(&x, Utc::now())).clone();
        assert_eq!((q.bid.as_ref().unwrap().price, q.bid.as_ref().unwrap().size), (dec!(1499.5), Some(dec!(20))));
        assert_eq!((q.ask.as_ref().unwrap().price, q.ask.as_ref().unwrap().size), (dec!(1500.25), Some(dec!(3))));
    }

    #[test]
    fn a_reject_names_the_symbol() {
        let mut md = Deribit.market_data(&settings(&[])).unwrap();
        md.subscribe(&[Symbol::new("BTC-31DEC99")]).unwrap();
        let y = message_from_pipes(
            "8=FIX.4.4|35=Y|49=DERIBITSERVER|56=tolmach-md|34=2|262=dr1|281=0|58=instrument not found|",
        );
        match md.on_message(&y, Utc::now()).as_slice() {
            [MdEvent::Rejected { symbol, reason, .. }] => {
                assert_eq!(symbol.as_ref(), Some(&Symbol::new("BTC-31DEC99")));
                assert!(reason.contains("instrument not found"), "{reason}");
            }
            other => panic!("{other:?}"),
        }
    }
}
