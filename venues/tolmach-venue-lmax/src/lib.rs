//! LMAX Global FIX (demo `london-demo`, and live).
//!
//! Quirks handled here:
//! * Logon: 553 = username, 554 = password, ResetSeqNumFlag=Y on every logon, FIX.4.4.
//! * Instruments are numeric: SecurityID (48) with SecurityIDSource (22) = 8. The 17 major
//!   pairs are built in ([`BUILTIN_IDS`]); others map through configuration.
//! * No SecurityListRequest (35=x): the venue answers with a session Reject.
//! * Market data arrives as full refreshes (35=W) with MDEntryDate/Time (272/273).
//! * Quantities are in contracts, both in market data and order entry.
//! * One session per account at a time: replicas run active/standby.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use tolmach_fix::{Message, OutMsg, tags};
use tolmach_model::book::Book;
use tolmach_model::md::MdEvent;
use tolmach_model::order::{CancelOrder, CancelReject, NewOrder, OrdType, OrderEvent, TimeInForce};
use tolmach_model::{Symbol, VenueId};
use tolmach_session::{GapPolicy, LogonContext, Precision, Schedule, SessionConfig, SessionHooks};
use tolmach_venue::util::{self, ReqIds};
use tolmach_venue::{
    Capabilities, MarketDataAdapter, OrderAdapter, Secret, SessionParts, SessionSettings, Venue, VenueError,
};

/// SecurityIDs of the major pairs. Each was checked on the demo feed (live price, and every
/// cross against its legs within 1.5 bp) and matches LMAX's published instrument lists, e.g.
/// <https://assets.lmaxstatic.com/csv/LMAXGlobal-uk-Instruments-LD4.csv>. Other instruments
/// (NZD/USD is 100613; metals and indices are six-digit too) go in configuration.
pub const BUILTIN_IDS: &[(&str, &str)] = &[
    ("EUR/USD", "4001"),
    ("GBP/USD", "4002"),
    ("EUR/GBP", "4003"),
    ("USD/JPY", "4004"),
    ("GBP/JPY", "4005"),
    ("EUR/JPY", "4006"),
    ("AUD/USD", "4007"),
    ("AUD/JPY", "4008"),
    ("CHF/JPY", "4009"),
    ("USD/CHF", "4010"),
    ("EUR/CHF", "4011"),
    ("GBP/CHF", "4012"),
    ("USD/CAD", "4013"),
    ("GBP/CAD", "4014"),
    ("EUR/CAD", "4015"),
    ("EUR/AUD", "4016"),
    ("GBP/AUD", "4017"),
];

pub struct Lmax;

impl Lmax {
    pub fn arc() -> Arc<dyn Venue> {
        Arc::new(Self)
    }
}

fn ids(s: &SessionSettings) -> BTreeMap<Symbol, String> {
    let mut m: BTreeMap<Symbol, String> = BUILTIN_IDS.iter().map(|(s, id)| (Symbol::new(*s), id.to_string())).collect();
    for i in &s.instruments {
        if let Some(id) = i.fields.get("security_id") {
            m.insert(i.symbol.clone(), id.clone());
        }
    }
    m
}

impl Venue for Lmax {
    fn id(&self) -> &'static str {
        "lmax"
    }

    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let username = s.credentials.get("username").cloned().unwrap_or_else(|| Secret::new(&s.sender_comp_id));
        let password = s.credential("password")?.clone();
        let mut config = SessionConfig::new("FIX.4.4", &s.sender_comp_id, &s.target_comp_id);
        config.heartbeat = s.heartbeat.unwrap_or(Duration::from_secs(30));
        config.reset_on_logon = true;
        config.gap_policy = GapPolicy::RequestResend;
        config.timestamp_precision = Precision::Millis;
        let schedule = match s.option("schedule") {
            Some("always") => Schedule::always(),
            _ => Schedule::fx_week(),
        };
        Ok(SessionParts {
            config,
            hooks: Arc::new(LmaxHooks { username, password }),
            schedule,
            capabilities: Capabilities { concurrent_sessions: false, resend: true },
        })
    }

    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        let ids = ids(s);
        Ok(Box::new(LmaxMd {
            venue: s.venue.clone(),
            depth: s.option_or("depth", 1u32)?,
            by_id: ids.iter().map(|(k, v)| (v.clone(), k.clone())).collect(),
            ids,
            subscribed: Vec::new(),
            req: ReqIds::new("lx"),
            books: BTreeMap::new(),
        }))
    }

    fn orders(&self, s: &SessionSettings) -> Result<Box<dyn OrderAdapter>, VenueError> {
        let ids = ids(s);
        Ok(Box::new(LmaxOrders {
            venue: s.venue.clone(),
            by_id: ids.iter().map(|(k, v)| (v.clone(), k.clone())).collect(),
            ids,
        }))
    }
}

struct LmaxHooks {
    username: Secret,
    password: Secret,
}

impl SessionHooks for LmaxHooks {
    fn decorate_logon(&self, logon: &mut OutMsg, _: &LogonContext<'_>) -> Result<(), String> {
        logon.push(tags::USERNAME, self.username.expose()).push(tags::PASSWORD, self.password.expose());
        Ok(())
    }
}

pub struct LmaxMd {
    venue: VenueId,
    depth: u32,
    ids: BTreeMap<Symbol, String>,
    by_id: BTreeMap<String, Symbol>,
    subscribed: Vec<Symbol>,
    req: ReqIds,
    books: BTreeMap<Symbol, Book>,
}

impl LmaxMd {
    fn security_id(&self, s: &Symbol) -> Result<&str, VenueError> {
        self.ids.get(s).map(String::as_str).ok_or_else(|| VenueError::UnknownInstrument(s.to_string()))
    }

    fn request(&self, id: &str, sec: &str, subscribe: bool) -> OutMsg {
        OutMsg::new("V")
            .with(tags::MD_REQ_ID, id)
            .with(tags::SUBSCRIPTION_REQUEST_TYPE, if subscribe { 1 } else { 2 })
            .with(tags::MARKET_DEPTH, self.depth)
            .with(tags::MD_UPDATE_TYPE, 0)
            .with(tags::NO_MD_ENTRY_TYPES, 2)
            .with(tags::MD_ENTRY_TYPE, 0)
            .with(tags::MD_ENTRY_TYPE, 1)
            .with(tags::NO_RELATED_SYM, 1)
            .with(tags::SECURITY_ID, sec)
            .with(tags::SECURITY_ID_SOURCE, 8)
    }
}

impl MarketDataAdapter for LmaxMd {
    fn subscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        let mut out = Vec::new();
        for s in symbols {
            let sec = self.security_id(s)?.to_string();
            let id = self.req.issue(s);
            out.push(self.request(&id, &sec, true));
            if !self.subscribed.contains(s) {
                self.subscribed.push(s.clone());
            }
        }
        Ok(out)
    }

    fn unsubscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        let mut out = Vec::new();
        for s in symbols {
            if let (Some(id), Ok(sec)) = (self.req.remove(s), self.security_id(s).map(str::to_string)) {
                out.push(self.request(&id, &sec, false));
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
        let symbol = msg
            .get(tags::SECURITY_ID)
            .and_then(|id| self.by_id.get(id).cloned())
            .or_else(|| msg.get(tags::MD_REQ_ID).and_then(|r| self.req.symbol(r).cloned()));
        let Some(symbol) = symbol else { return Vec::new() };
        let entries = util::md_entries(msg);
        let venue_time = entries
            .iter()
            .filter_map(|e| e.entry_time)
            .max()
            .or_else(|| msg.get(tags::SENDING_TIME).and_then(tolmach_fix::parse_utc_timestamp));
        let book = self.books.entry(symbol.clone()).or_default();
        util::apply_entries(book, msg.msg_type(), &entries);
        vec![MdEvent::Quote(util::quote_from_book(&self.venue, &symbol, book, true, venue_time, recv_time))]
    }

    fn reset(&mut self) {
        self.req.clear();
        self.books.clear();
    }

    fn symbols(&self) -> Vec<Symbol> {
        self.subscribed.clone()
    }
}

pub struct LmaxOrders {
    venue: VenueId,
    ids: BTreeMap<Symbol, String>,
    by_id: BTreeMap<String, Symbol>,
}

impl OrderAdapter for LmaxOrders {
    fn new_order(&mut self, o: &NewOrder, now: DateTime<Utc>) -> Result<OutMsg, VenueError> {
        let sec = self.ids.get(&o.symbol).ok_or_else(|| VenueError::UnknownInstrument(o.symbol.to_string()))?;
        let mut m = OutMsg::new("D")
            .with(tags::CL_ORD_ID, &o.cl_ord_id)
            .with(tags::SECURITY_ID, sec)
            .with(tags::SECURITY_ID_SOURCE, 8)
            .with(tags::SIDE, util::fix_side(o.side))
            .with(tags::TRANSACT_TIME, tolmach_fix::format_utc_timestamp(now, Precision::Millis))
            .with(tags::ORDER_QTY, o.qty)
            .with(
                tags::ORD_TYPE,
                match o.ord_type {
                    OrdType::Market => "1",
                    OrdType::Limit => "2",
                },
            );
        if let Some(p) = o.price {
            m.push(tags::PRICE, p);
        }
        m.push(
            tags::TIME_IN_FORCE,
            match o.tif {
                TimeInForce::Day => "0",
                TimeInForce::Gtc => "1",
                TimeInForce::Ioc => "3",
                TimeInForce::Fok => "4",
            },
        );
        Ok(m)
    }

    fn cancel(&mut self, c: &CancelOrder, now: DateTime<Utc>) -> Result<OutMsg, VenueError> {
        let sec = self.ids.get(&c.symbol).ok_or_else(|| VenueError::UnknownInstrument(c.symbol.to_string()))?;
        Ok(OutMsg::new("F")
            .with(tags::ORIG_CL_ORD_ID, &c.orig_cl_ord_id)
            .with(tags::CL_ORD_ID, &c.cl_ord_id)
            .with(tags::SECURITY_ID, sec)
            .with(tags::SECURITY_ID_SOURCE, 8)
            .with(tags::SIDE, util::fix_side(c.side))
            .with(tags::TRANSACT_TIME, tolmach_fix::format_utc_timestamp(now, Precision::Millis))
            .with(tags::ORDER_QTY, c.qty))
    }

    fn on_message(&mut self, msg: &Message) -> Option<OrderEvent> {
        let symbol = msg.get(tags::SECURITY_ID).and_then(|id| self.by_id.get(id).cloned());
        match msg.msg_type() {
            "8" => util::execution(&self.venue, msg, symbol).map(OrderEvent::Execution),
            "9" => Some(OrderEvent::CancelReject(CancelReject {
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
    use tolmach_venue::{InstrumentSpec, Role};

    fn settings() -> SessionSettings {
        SessionSettings {
            venue: VenueId::new("lmax"),
            role: Role::MarketData,
            sender_comp_id: "demo-user".into(),
            target_comp_id: "LMXBDM".into(),
            heartbeat: None,
            credentials: [("password".to_string(), Secret::new("pw"))].into(),
            options: BTreeMap::new(),
            instruments: vec![InstrumentSpec {
                symbol: Symbol::new("GBP/USD"),
                fields: [("security_id".to_string(), "4002".to_string())].into(),
            }],
        }
    }

    #[test]
    fn logon_uses_username_and_reset() {
        let parts = Lmax.session(&settings()).unwrap();
        let mut logon = OutMsg::new("A");
        let ctx = LogonContext {
            begin_string: "FIX.4.4",
            msg_seq_num: 1,
            sending_time: "",
            sender_comp_id: "demo-user",
            target_comp_id: "LMXBDM",
        };
        parts.hooks.decorate_logon(&mut logon, &ctx).unwrap();
        assert_eq!((logon.get(553), logon.get(554)), (Some("demo-user"), Some("pw")));
        assert!(parts.config.reset_on_logon);
        assert!(!parts.capabilities.concurrent_sessions);
    }

    /// Captured from fix-marketdata.london-demo.lmax.com on 2026-12-17 (MDReqID swapped).
    #[test]
    fn decodes_demo_snapshot() {
        let mut md = Lmax.market_data(&settings()).unwrap();
        let reqs = md.subscribe(&[Symbol::new("EUR/USD")]).unwrap();
        assert_eq!((reqs[0].get(48), reqs[0].get(22), reqs[0].get(264)), (Some("4001"), Some("8"), Some("1")));
        let w = message_from_pipes(
            "8=FIX.4.4|9=168|35=W|49=LMXBDM|56=gecube|34=2|52=20261217-04:34:34.661|262=probe-1|48=4001|22=8|268=2|269=0|270=1.06767|271=150|272=20261217|273=04:34:33.957|269=1|270=1.06772|271=300|",
        );
        let MdEvent::Quote(q) = &md.on_message(&w, Utc::now())[0] else { panic!() };
        assert_eq!(q.key.symbol, Symbol::new("EUR/USD"));
        assert_eq!((q.bid.unwrap().price, q.bid.unwrap().size), (dec!(1.06767), Some(dec!(150))));
        assert_eq!(q.ask.unwrap().price, dec!(1.06772));
        assert_eq!(q.venue_time.unwrap().to_rfc3339(), "2026-12-17T04:34:33.957+00:00", "MDEntryTime, not SendingTime");
    }

    #[test]
    fn configured_instrument_and_unknown_one() {
        let mut s = settings();
        s.instruments = vec![InstrumentSpec {
            symbol: Symbol::new("NZD/USD"),
            fields: [("security_id".to_string(), "100613".to_string())].into(),
        }];
        let mut md = Lmax.market_data(&s).unwrap();
        assert_eq!(md.subscribe(&[Symbol::new("GBP/AUD")]).unwrap()[0].get(48), Some("4017"), "built in");
        assert_eq!(md.subscribe(&[Symbol::new("NZD/USD")]).unwrap()[0].get(48), Some("100613"), "configured");
        assert!(matches!(md.subscribe(&[Symbol::new("XAU/USD")]), Err(VenueError::UnknownInstrument(_))));
    }
}
