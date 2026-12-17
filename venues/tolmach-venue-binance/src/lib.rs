//! Binance Spot FIX (`fix-md`, `fix-oe`; testnet and production).
//!
//! Quirks handled here:
//! * Logon is signed: RawData (96) is the base64 Ed25519 signature of
//!   `A|SenderCompID|TargetCompID|MsgSeqNum|SendingTime` joined by SOH; 553 is the API key.
//! * MessageHandling (25035) is required on Logon; ResetSeqNumFlag must be `Y`.
//! * ResendRequest is not supported: gaps are accepted (a newer book update supersedes).
//! * Messages from the venue carry microsecond timestamps and zero-padded BodyLength
//!   (handled by the codec), plus custom tags (25044 LastBookUpdateID).
//! * News (35=B) announces maintenance: reconnect before the venue cuts us off.
//! * Several sessions per account may be open at once, so replicas can run hot-hot.
//! * SenderCompID must match `^[a-zA-Z0-9-_]{1,8}$` and be unique among the account's active
//!   sessions; after a session ends without Logout its SenderCompID stays blocked for twice
//!   the heartbeat interval. Use `sender_comp_id = "auto"` to derive a per-replica id, so a
//!   standby taking over after a crash is not locked out by the dead leader's id.
//! * Symbols: canonical `BTC/USDT` is `BTCUSDT` on the wire.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use chrono::{DateTime, Utc};
use ed25519_dalek::pkcs8::DecodePrivateKey;
use ed25519_dalek::{Signer, SigningKey};
use tolmach_fix::{Message, OutMsg, SOH, tags};
use tolmach_model::book::Book;
use tolmach_model::md::{MdEvent, Quote};
use tolmach_model::order::{CancelOrder, NewOrder, OrdType, OrderEvent, TimeInForce};
use tolmach_model::{InstrumentKey, Symbol, VenueId};
use tolmach_session::{GapPolicy, Hint, LogonContext, Precision, Schedule, SessionConfig, SessionHooks};
use tolmach_venue::util::{self, MdEntry, ReqIds, TopOfBook};
use tolmach_venue::{Capabilities, MarketDataAdapter, OrderAdapter, SessionParts, SessionSettings, Venue, VenueError};

pub struct Binance;

impl Binance {
    pub fn arc() -> Arc<dyn Venue> {
        Arc::new(Self)
    }
}

/// Canonical `BTC/USDT` to `BTCUSDT`, unless the instrument sets `venue_symbol`.
fn symbol_map(s: &SessionSettings) -> BTreeMap<Symbol, String> {
    s.instruments
        .iter()
        .map(|i| {
            let wire = i.fields.get("venue_symbol").cloned().unwrap_or_else(|| i.symbol.as_str().replace('/', ""));
            (i.symbol.clone(), wire)
        })
        .collect()
}

fn wire_symbol(map: &BTreeMap<Symbol, String>, s: &Symbol) -> String {
    map.get(s).cloned().unwrap_or_else(|| s.as_str().replace('/', ""))
}

impl Venue for Binance {
    fn id(&self) -> &'static str {
        "binance"
    }

    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let sender = sender_comp_id(s)?;
        let pem = s.credential("private_key_pem")?;
        let key = SigningKey::from_pkcs8_pem(pem.expose())
            .map_err(|e| VenueError::Credentials(format!("Ed25519 private key: {e}")))?;
        let api_key = s.credential("api_key")?.expose().to_string();
        let mut config = SessionConfig::new("FIX.4.4", &sender, &s.target_comp_id);
        config.heartbeat =
            s.heartbeat.unwrap_or(Duration::from_secs(30)).clamp(Duration::from_secs(5), Duration::from_secs(60));
        config.reset_on_logon = true;
        config.gap_policy = GapPolicy::Accept;
        config.timestamp_precision = Precision::Millis;
        let message_handling = s.option_or("message_handling", 2u8)?;
        Ok(SessionParts {
            config,
            hooks: Arc::new(BinanceHooks { key, api_key, message_handling }),
            schedule: Schedule::always(),
            capabilities: Capabilities { concurrent_sessions: true, resend: false },
        })
    }

    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        Ok(Box::new(BinanceMd {
            venue: s.venue.clone(),
            depth: s.option_or("depth", 1u32)?,
            symbols: symbol_map(s),
            by_wire: symbol_map(s).into_iter().map(|(k, v)| (v, k)).collect(),
            subscribed: Vec::new(),
            ids: ReqIds::new("bn"),
            books: BTreeMap::new(),
            tops: BTreeMap::new(),
        }))
    }

    fn orders(&self, s: &SessionSettings) -> Result<Box<dyn OrderAdapter>, VenueError> {
        let symbols = symbol_map(s);
        Ok(Box::new(BinanceOrders {
            venue: s.venue.clone(),
            by_wire: symbols.iter().map(|(k, v)| (v.clone(), k.clone())).collect(),
            symbols,
        }))
    }
}

/// The configured SenderCompID, or with `auto` one derived from the replica name
/// (option `replica`, set by the server): `T` and seven hex digits of its FNV-1a hash.
pub fn sender_comp_id(s: &SessionSettings) -> Result<String, VenueError> {
    let id = if s.sender_comp_id == "auto" {
        let replica = s.option("replica").unwrap_or("tolmach");
        let h = replica.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
        format!("T{:07x}", h & 0x0fff_ffff)
    } else {
        s.sender_comp_id.clone()
    };
    let ok = (1..=8).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        return Err(VenueError::Config(format!(
            "Binance SenderCompID `{id}` must match ^[a-zA-Z0-9-_]{{1,8}}$ (or use \"auto\")"
        )));
    }
    Ok(id)
}

pub struct BinanceHooks {
    key: SigningKey,
    api_key: String,
    message_handling: u8,
}

/// The exact bytes Binance verifies.
pub fn logon_payload(ctx: &LogonContext<'_>) -> String {
    let soh = char::from(SOH);
    format!("A{soh}{}{soh}{}{soh}{}{soh}{}", ctx.sender_comp_id, ctx.target_comp_id, ctx.msg_seq_num, ctx.sending_time)
}

impl SessionHooks for BinanceHooks {
    fn decorate_logon(&self, logon: &mut OutMsg, ctx: &LogonContext<'_>) -> Result<(), String> {
        let sig = self.key.sign(logon_payload(ctx).as_bytes());
        let raw = base64::engine::general_purpose::STANDARD.encode(sig.to_bytes());
        // Binance's documented order: 95, 96 before 98/108/141, then 553 and 25035.
        let tail = std::mem::take(&mut logon.fields);
        logon.push(tags::RAW_DATA_LENGTH, raw.len()).push(tags::RAW_DATA, raw);
        logon.fields.extend(tail);
        logon.push(tags::USERNAME, &self.api_key).push(25035, self.message_handling);
        Ok(())
    }

    fn inspect(&self, msg: &Message) -> Option<Hint> {
        (msg.msg_type() == "B")
            .then(|| Hint::ReconnectSoon { reason: msg.get(tags::HEADLINE).unwrap_or("maintenance").to_string() })
    }
}

pub struct BinanceMd {
    venue: VenueId,
    depth: u32,
    symbols: BTreeMap<Symbol, String>,
    by_wire: BTreeMap<String, Symbol>,
    subscribed: Vec<Symbol>,
    ids: ReqIds,
    books: BTreeMap<Symbol, Book>,
    tops: BTreeMap<Symbol, TopOfBook>,
}

impl BinanceMd {
    fn request(&self, id: &str, wire: &str, subscribe: bool) -> OutMsg {
        let mut m = OutMsg::new("V")
            .with(tags::MD_REQ_ID, id)
            .with(tags::SUBSCRIPTION_REQUEST_TYPE, if subscribe { 1 } else { 2 });
        if subscribe {
            m.push(tags::MARKET_DEPTH, self.depth).push(tags::AGGREGATED_BOOK, "Y");
        }
        m.push(tags::NO_RELATED_SYM, 1).push(tags::SYMBOL, wire);
        if subscribe {
            m.push(tags::NO_MD_ENTRY_TYPES, 2).push(tags::MD_ENTRY_TYPE, 0).push(tags::MD_ENTRY_TYPE, 1);
        }
        m
    }

    fn symbol_of(&self, msg: &Message, entries: &[MdEntry]) -> Option<Symbol> {
        msg.get(tags::SYMBOL)
            .or_else(|| entries.iter().find_map(|e| e.symbol.as_deref()))
            .and_then(|w| self.by_wire.get(w).cloned().or_else(|| Some(Symbol::new(w))))
            .or_else(|| msg.get(tags::MD_REQ_ID).and_then(|id| self.ids.symbol(id).cloned()))
    }
}

impl MarketDataAdapter for BinanceMd {
    fn subscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        let mut out = Vec::new();
        for s in symbols {
            let wire = wire_symbol(&self.symbols, s);
            self.by_wire.entry(wire.clone()).or_insert_with(|| s.clone());
            let id = self.ids.issue(s);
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
            if let Some(id) = self.ids.remove(s) {
                out.push(self.request(&id, &wire_symbol(&self.symbols, s), false));
            }
            self.subscribed.retain(|x| x != s);
            self.books.remove(s);
            self.tops.remove(s);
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
            "Y" => return vec![util::md_reject(msg, &self.ids)],
            _ => return Vec::new(),
        }
        let entries = util::md_entries(msg);
        let Some(symbol) = self.symbol_of(msg, &entries) else { return Vec::new() };
        let venue_time = msg.get(tags::SENDING_TIME).and_then(tolmach_fix::parse_utc_timestamp);
        let (bid, ask) = if self.depth <= 1 {
            // Book ticker: every entry replaces its side's best level.
            let top = self.tops.entry(symbol.clone()).or_default();
            if msg.msg_type() == "W" {
                *top = TopOfBook::default();
            }
            for e in &entries {
                if let Some(side) = e.side {
                    if e.action == Some('2') {
                        top.set(side, None, None);
                    } else {
                        top.set(side, e.price, e.size);
                    }
                }
            }
            (top.bid, top.ask)
        } else {
            let book = self.books.entry(symbol.clone()).or_default();
            util::apply_entries(book, msg.msg_type(), &entries);
            (book.best_bid(), book.best_ask())
        };
        vec![MdEvent::Quote(Quote {
            key: InstrumentKey { venue: self.venue.clone(), symbol },
            bid,
            ask,
            tradable: true,
            venue_time,
            recv_time,
        })]
    }

    fn reset(&mut self) {
        self.ids.clear();
        self.books.clear();
        self.tops.clear();
    }

    fn symbols(&self) -> Vec<Symbol> {
        self.subscribed.clone()
    }
}

pub struct BinanceOrders {
    venue: VenueId,
    symbols: BTreeMap<Symbol, String>,
    by_wire: BTreeMap<String, Symbol>,
}

impl OrderAdapter for BinanceOrders {
    fn new_order(&mut self, o: &NewOrder, _now: DateTime<Utc>) -> Result<OutMsg, VenueError> {
        // Remember the canonical name, so execution reports come back as `BTC/USDT`.
        self.by_wire.entry(wire_symbol(&self.symbols, &o.symbol)).or_insert_with(|| o.symbol.clone());
        let mut m = OutMsg::new("D").with(tags::CL_ORD_ID, &o.cl_ord_id).with(tags::ORDER_QTY, o.qty).with(
            tags::ORD_TYPE,
            match o.ord_type {
                OrdType::Market => "1",
                OrdType::Limit => "2",
            },
        );
        if let Some(p) = o.price {
            m.push(tags::PRICE, p);
        }
        m.push(tags::SIDE, util::fix_side(o.side)).push(tags::SYMBOL, wire_symbol(&self.symbols, &o.symbol));
        if o.ord_type == OrdType::Limit {
            m.push(
                tags::TIME_IN_FORCE,
                match o.tif {
                    TimeInForce::Gtc => "1",
                    TimeInForce::Ioc => "3",
                    TimeInForce::Fok => "4",
                    TimeInForce::Day => return Err(VenueError::Unsupported("TimeInForce DAY")),
                },
            );
        }
        Ok(m)
    }

    fn cancel(&mut self, c: &CancelOrder, _now: DateTime<Utc>) -> Result<OutMsg, VenueError> {
        // A replica that took over may cancel orders it never placed: learn the name here too.
        self.by_wire.entry(wire_symbol(&self.symbols, &c.symbol)).or_insert_with(|| c.symbol.clone());
        let mut m = OutMsg::new("F").with(tags::CL_ORD_ID, &c.cl_ord_id).with(tags::ORIG_CL_ORD_ID, &c.orig_cl_ord_id);
        if let Some(id) = &c.order_id {
            m.push(tags::ORDER_ID, id);
        }
        m.push(tags::SYMBOL, wire_symbol(&self.symbols, &c.symbol));
        Ok(m)
    }

    fn on_message(&mut self, msg: &Message) -> Option<OrderEvent> {
        let symbol = msg.get(tags::SYMBOL).map(|w| self.by_wire.get(w).cloned().unwrap_or_else(|| Symbol::new(w)));
        match msg.msg_type() {
            "8" => {
                let mut e = util::execution(&self.venue, msg, symbol)?;
                // Binance sends CumQuoteQty (25017) instead of AvgPx.
                if e.avg_px.is_none()
                    && let (Some(quote), Some(cum)) = (tolmach_venue::decimal(msg.get(25017)), e.cum_qty)
                    && !cum.is_zero()
                {
                    e.avg_px = Some((quote / cum).normalize());
                }
                if let Some(code) = msg.get(25016) {
                    e.text = Some(format!("{} ({code})", e.text.unwrap_or_default()));
                }
                Some(OrderEvent::Execution(e))
            }
            "9" => Some(OrderEvent::CancelReject(tolmach_model::order::CancelReject {
                venue: self.venue.clone(),
                cl_ord_id: msg.get(tags::CL_ORD_ID)?.to_string(),
                orig_cl_ord_id: msg.get(tags::ORIG_CL_ORD_ID).map(str::to_string),
                text: msg.get(tags::TEXT).map(str::to_string),
            })),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::dec;
    use tolmach_fix::message_from_pipes;
    use tolmach_venue::{InstrumentSpec, Role, Secret};

    /// Published in the Binance FIX documentation as an example; not a real key.
    const DOC_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIIJEYWtGBrhACmb9Dvy+qa8WEf0lQOl1s4CLIAB9m89u\n-----END PRIVATE KEY-----\n";
    const DOC_API_KEY: &str = "sBRXrJx2DsOraMXOaUovEhgVRcjOvCtQwnWj8VxkOh1xqboS02SPGfKi2h8spZJb";

    fn settings() -> SessionSettings {
        SessionSettings {
            venue: VenueId::new("binance"),
            role: Role::MarketData,
            sender_comp_id: "EXAMPLE".into(),
            target_comp_id: "SPOT".into(),
            heartbeat: None,
            credentials: [
                ("private_key_pem".to_string(), Secret::new(DOC_KEY)),
                ("api_key".to_string(), Secret::new(DOC_API_KEY)),
            ]
            .into(),
            options: BTreeMap::new(),
            instruments: vec![InstrumentSpec { symbol: Symbol::new("BTC/USDT"), fields: BTreeMap::new() }],
        }
    }

    #[test]
    fn logon_signature_matches_the_documentation() {
        let parts = Binance.session(&settings()).unwrap();
        let mut logon = OutMsg::new("A").with(98, 0).with(108, 30).with(141, "Y");
        let ctx = LogonContext {
            begin_string: "FIX.4.4",
            msg_seq_num: 1,
            sending_time: "20240627-11:17:25.223",
            sender_comp_id: "EXAMPLE",
            target_comp_id: "SPOT",
        };
        parts.hooks.decorate_logon(&mut logon, &ctx).unwrap();
        assert_eq!(
            logon.get(96),
            Some("4MHXelVVcpkdwuLbl6n73HQUXUf1dse2PCgT1DYqW9w8AVZ1RACFGM+5UdlGPrQHrgtS3CvsRURC1oj73j8gCA==")
        );
        let order: Vec<u32> = logon.fields.iter().map(|(t, _)| *t).collect();
        assert_eq!(order, [95, 96, 98, 108, 141, 553, 25035]);
        assert!(parts.config.reset_on_logon);
        assert_eq!(parts.config.gap_policy, GapPolicy::Accept);
    }

    #[test]
    fn book_ticker_snapshot_then_increments_from_testnet_capture() {
        let mut md = Binance.market_data(&settings()).unwrap();
        let reqs = md.subscribe(&[Symbol::new("BTC/USDT")]).unwrap();
        assert_eq!(reqs[0].get(55), Some("BTCUSDT"));
        assert_eq!(reqs[0].get(264), Some("1"));
        let id = reqs[0].get(262).unwrap().to_string();
        let now = Utc::now();
        // Captured from fix-md.testnet.binance.vision on 2026-12-16 (MDReqID swapped for ours).
        let w = message_from_pipes(&format!(
            "8=FIX.4.4|9=0000177|35=W|49=SPOT|56=GWPROBE1|34=2|52=20261216-22:04:16.795676|262={id}|55=BTCUSDT|25044=6027142|268=2|269=0|270=44131.32000000|271=4.79245000|269=1|270=44131.33000000|271=1.66348000|"
        ));
        let x = message_from_pipes(&format!(
            "8=FIX.4.4|9=0000143|35=X|49=SPOT|56=GWPROBE1|34=3|52=20261216-22:04:16.865588|262={id}|268=1|279=1|269=1|270=44131.34000000|271=1.66321000|55=BTCUSDT|25044=6027145|"
        ));
        let q1 = match &md.on_message(&w, now)[0] {
            MdEvent::Quote(q) => q.clone(),
            e => panic!("{e:?}"),
        };
        assert_eq!(q1.key.symbol, Symbol::new("BTC/USDT"));
        assert_eq!(q1.bid.unwrap().price, dec!(44131.32));
        assert_eq!(q1.ask.unwrap().price, dec!(44131.33));
        let q2 = match &md.on_message(&x, now)[0] {
            MdEvent::Quote(q) => q.clone(),
            e => panic!("{e:?}"),
        };
        assert_eq!(q2.bid.unwrap().price, dec!(44131.32), "bid untouched");
        assert_eq!(q2.ask.unwrap().price, dec!(44131.34), "ask replaced, not added as a level");
        assert_eq!(q2.venue_time.unwrap().timestamp_subsec_micros(), 865_588);
    }

    #[test]
    fn sender_comp_id_auto_is_per_replica_and_valid() {
        let mut a = settings();
        a.sender_comp_id = "auto".into();
        a.options.insert("replica".into(), "tolmach-7f9c-abcde".into());
        let mut b = a.clone();
        b.options.insert("replica".into(), "tolmach-7f9c-fghij".into());
        let (ia, ib) = (sender_comp_id(&a).unwrap(), sender_comp_id(&b).unwrap());
        assert_eq!(ia.len(), 8);
        assert_ne!(ia, ib);
        assert_eq!(ia, sender_comp_id(&a).unwrap(), "stable across restarts of the same pod name");
        let mut bad = settings();
        bad.sender_comp_id = "TOLMACH-tolmach-pod".into();
        assert!(matches!(Binance.session(&bad), Err(VenueError::Config(_))));
    }

    #[test]
    fn news_means_reconnect_soon() {
        let parts = Binance.session(&settings()).unwrap();
        let news = message_from_pipes(
            "8=FIX.4.4|35=B|49=SPOT|56=OE|34=4|52=20240924-21:07:35.773537|148=You'll be disconnected in 30 seconds. Please reconnect.|",
        );
        assert!(matches!(parts.hooks.inspect(&news), Some(Hint::ReconnectSoon { .. })));
    }

    #[test]
    fn orders_map_to_binance_fields() {
        let mut oe = Binance.orders(&settings()).unwrap();
        let o = NewOrder {
            venue: VenueId::new("binance"),
            cl_ord_id: "t1".into(),
            symbol: Symbol::new("BTC/USDT"),
            side: tolmach_model::order::Side::Buy,
            qty: dec!(0.001),
            ord_type: OrdType::Limit,
            price: Some(dec!(10000)),
            tif: TimeInForce::Gtc,
            account: None,
        };
        let m = oe.new_order(&o, Utc::now()).unwrap();
        assert_eq!((m.get(55), m.get(40), m.get(59), m.get(54)), (Some("BTCUSDT"), Some("2"), Some("1"), Some("1")));
        let er = message_from_pipes(
            "8=FIX.4.4|35=8|49=SPOT|56=X|34=2|52=20240612-08:52:21.636837|17=1|11=t1|37=42|38=0.001|40=2|54=1|55=BTCUSDT|44=10000|59=1|150=0|14=0|151=0.001|32=0|39=0|",
        );
        let mut fresh = Binance.orders(&SessionSettings { instruments: vec![], ..settings() }).unwrap();
        fresh.new_order(&o, Utc::now()).unwrap();
        match fresh.on_message(&er) {
            Some(OrderEvent::Execution(e)) => {
                assert_eq!(e.symbol, Some(Symbol::new("BTC/USDT")), "learned from the order")
            }
            other => panic!("{other:?}"),
        }
        // A market fill as the testnet reports it: no AvgPx, CumQuoteQty instead.
        let fill = message_from_pipes(
            "8=FIX.4.4|35=8|49=SPOT|56=X|34=3|52=20261217-05:55:45.632922|17=2|11=t2|37=43|38=0.0003|40=1|54=1|55=BTCUSDT|150=F|14=0.0003|151=0|32=0.0003|31=45097.33|25017=13.529199|39=2|",
        );
        match oe.on_message(&fill) {
            Some(OrderEvent::Execution(e)) => assert_eq!(e.avg_px, Some(dec!(45097.33))),
            other => panic!("{other:?}"),
        }
        match oe.on_message(&er) {
            Some(OrderEvent::Execution(e)) => {
                assert_eq!(e.status, tolmach_model::order::OrderStatus::New);
                assert_eq!(e.symbol, Some(Symbol::new("BTC/USDT")));
                assert_eq!(e.order_id.as_deref(), Some("42"));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn deep_book_uses_price_levels() {
        let mut s = settings();
        s.options.insert("depth".into(), "5".into());
        let mut md = Binance.market_data(&s).unwrap();
        md.subscribe(&[Symbol::new("BTC/USDT")]).unwrap();
        let now = Utc::now();
        let w = message_from_pipes(
            "8=FIX.4.4|35=W|49=SPOT|56=X|34=2|52=20261216-22:04:16.795676|55=BTCUSDT|268=2|269=0|270=100|271=1|269=1|270=101|271=1|",
        );
        let x = message_from_pipes(
            "8=FIX.4.4|35=X|49=SPOT|56=X|34=3|52=20261216-22:04:16.795676|268=2|279=2|269=1|270=101|55=BTCUSDT|279=0|269=1|270=102|271=3|55=BTCUSDT|",
        );
        md.on_message(&w, now);
        let MdEvent::Quote(q) = &md.on_message(&x, now)[0] else { panic!() };
        assert_eq!(q.ask.unwrap().price, dec!(102));
    }
}
