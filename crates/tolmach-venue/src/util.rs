//! Shared helpers for adapters: market data entries, request ids, execution reports.

use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use tolmach_fix::{Message, tags};
use tolmach_model::book::{Book, BookSide, LevelUpdate};
use tolmach_model::md::{Level, MdEvent, Quote};
use tolmach_model::order::{CancelReject, Execution, OrderStatus, Side};
use tolmach_model::{InstrumentKey, Symbol, VenueId};

use crate::decimal;

/// One MD entry (269/270/271/279/276) from a W or X message.
#[derive(Clone, Debug, PartialEq)]
pub struct MdEntry {
    pub side: Option<BookSide>,
    pub price: Option<rust_decimal::Decimal>,
    pub size: Option<rust_decimal::Decimal>,
    /// MDUpdateAction (279): 0 new, 1 change, 2 delete. `None` in full refreshes.
    pub action: Option<char>,
    pub condition: Option<String>,
    pub symbol: Option<String>,
    pub entry_time: Option<DateTime<Utc>>,
    /// MinQty (110).
    pub min_size: Option<rust_decimal::Decimal>,
    /// QuoteEntryID (299).
    pub quote_ref: Option<String>,
}

/// Reads the MD entries of a W (delimiter 269) or X (delimiter 279) message.
pub fn md_entries(msg: &Message) -> Vec<MdEntry> {
    let delim = if msg.msg_type() == "X" { tags::MD_UPDATE_ACTION } else { tags::MD_ENTRY_TYPE };
    msg.groups(tags::NO_MD_ENTRIES, delim)
        .into_iter()
        .map(|g| {
            let date = g.get(tags::MD_ENTRY_DATE).and_then(|d| NaiveDate::parse_from_str(d, "%Y%m%d").ok());
            let time = g.get(tags::MD_ENTRY_TIME).and_then(|t| {
                NaiveTime::parse_from_str(t, "%H:%M:%S%.f").or_else(|_| NaiveTime::parse_from_str(t, "%H:%M:%S")).ok()
            });
            MdEntry {
                side: match g.get(tags::MD_ENTRY_TYPE) {
                    Some("0") => Some(BookSide::Bid),
                    Some("1") => Some(BookSide::Ask),
                    _ => None,
                },
                price: decimal(g.get(tags::MD_ENTRY_PX)),
                size: decimal(g.get(tags::MD_ENTRY_SIZE)),
                action: g.get(tags::MD_UPDATE_ACTION).and_then(|a| a.chars().next()),
                condition: g.get(tags::QUOTE_CONDITION).map(str::to_string),
                symbol: g.get(tags::SYMBOL).map(str::to_string),
                min_size: decimal(g.get(tags::MIN_QTY)),
                quote_ref: g.get(tags::QUOTE_ENTRY_ID).map(str::to_string),
                entry_time: match (date, time) {
                    (Some(d), Some(t)) => Some(d.and_time(t).and_utc()),
                    _ => None,
                },
            }
        })
        .collect()
}

/// Applies entries to a book: a full refresh replaces it, an increment edits it.
pub fn apply_entries(book: &mut Book, msg_type: &str, entries: &[MdEntry]) {
    if msg_type == "W" {
        book.replace(entries.iter().filter_map(|e| {
            let price = e.price.filter(|p| !p.is_zero())?;
            Some((e.side?, price, e.size.unwrap_or_default()))
        }));
        return;
    }
    for e in entries {
        let (Some(side), Some(price)) = (e.side, e.price) else { continue };
        match e.action {
            Some('2') => book.apply(LevelUpdate::Delete { side, price }),
            _ => book.apply(LevelUpdate::Set { side, price, size: e.size.unwrap_or_default() }),
        }
    }
}

/// A quote from a book: the best levels, and `depth` levels per side when `depth > 1`.
pub fn quote_from_book(
    venue: &VenueId,
    symbol: &Symbol,
    book: &Book,
    depth: usize,
    tradable: bool,
    venue_time: Option<DateTime<Utc>>,
    recv_time: DateTime<Utc>,
) -> Quote {
    let key = InstrumentKey { venue: venue.clone(), symbol: symbol.clone() };
    if depth > 1 {
        let (bids, asks) = book.depth(depth);
        return Quote::from_depth(key, bids, asks, tradable, venue_time, recv_time);
    }
    Quote {
        key,
        bid: book.best_bid(),
        ask: book.best_ask(),
        bids: vec![],
        asks: vec![],
        tradable,
        venue_time,
        recv_time,
    }
}

/// The levels of one side from a full refresh, best first, keeping each entry's MinQty,
/// QuoteEntryID and QuoteCondition (`B` is not tradable). Entries without a price are skipped.
pub fn levels_from_entries(entries: &[MdEntry], side: BookSide) -> Vec<Level> {
    let mut v: Vec<Level> = entries
        .iter()
        .filter(|e| e.side == Some(side))
        .filter_map(|e| {
            let price = e.price.filter(|p| !p.is_zero())?;
            Some(Level {
                price,
                size: e.size,
                min_size: e.min_size,
                quote_ref: e.quote_ref.clone(),
                tradable: e.condition.as_deref().unwrap_or("A") != "B",
            })
        })
        .collect();
    match side {
        BookSide::Bid => v.sort_by_key(|l| std::cmp::Reverse(l.price)),
        BookSide::Ask => v.sort_by_key(|l| l.price),
    }
    v
}

/// Top of book kept side by side, for "book ticker" feeds where each update replaces a
/// side's best level rather than editing a price level (Binance with depth 1).
#[derive(Clone, Debug, Default)]
pub struct TopOfBook {
    pub bid: Option<Level>,
    pub ask: Option<Level>,
}

impl TopOfBook {
    pub fn set(&mut self, side: BookSide, price: Option<rust_decimal::Decimal>, size: Option<rust_decimal::Decimal>) {
        let lvl = price.filter(|p| !p.is_zero()).map(|price| Level::new(price, size));
        match side {
            BookSide::Bid => self.bid = lvl,
            BookSide::Ask => self.ask = lvl,
        }
    }
}

/// MDReqID bookkeeping: one id per symbol per connection.
#[derive(Debug, Default)]
pub struct ReqIds {
    prefix: String,
    counter: u64,
    by_symbol: BTreeMap<Symbol, String>,
    by_id: BTreeMap<String, Symbol>,
}

impl ReqIds {
    pub fn new(prefix: impl Into<String>) -> Self {
        Self { prefix: prefix.into(), ..Default::default() }
    }
    pub fn issue(&mut self, s: &Symbol) -> String {
        self.counter += 1;
        let id = format!("{}{}", self.prefix, self.counter);
        if let Some(old) = self.by_symbol.insert(s.clone(), id.clone()) {
            self.by_id.remove(&old);
        }
        self.by_id.insert(id.clone(), s.clone());
        id
    }
    pub fn remove(&mut self, s: &Symbol) -> Option<String> {
        let id = self.by_symbol.remove(s)?;
        self.by_id.remove(&id);
        Some(id)
    }
    pub fn symbol(&self, id: &str) -> Option<&Symbol> {
        self.by_id.get(id)
    }
    pub fn id(&self, s: &Symbol) -> Option<&str> {
        self.by_symbol.get(s).map(String::as_str)
    }
    pub fn clear(&mut self) {
        self.by_symbol.clear();
        self.by_id.clear();
    }
}

/// MarketDataRequestReject (35=Y) to an event.
pub fn md_reject(msg: &Message, ids: &ReqIds) -> MdEvent {
    let req_id = msg.get(tags::MD_REQ_ID).unwrap_or_default().to_string();
    let reason =
        [msg.get(tags::MD_REQ_REJ_REASON).map(|r| format!("reason {r}")), msg.get(tags::TEXT).map(str::to_string)]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join(": ");
    MdEvent::Rejected { symbol: ids.symbol(&req_id).cloned(), req_id, reason }
}

/// Standard ExecutionReport (35=8) fields; venues add their own on top.
/// A LocalMktDate (YYYYMMDD).
fn local_date(v: Option<&str>) -> Option<NaiveDate> {
    NaiveDate::parse_from_str(v?, "%Y%m%d").ok()
}

/// An ExecutionReport (35=8), normalised. `None` when it lacks ClOrdID or OrdStatus, or the
/// OrdStatus is one the model has no state for (logged, so a dropped report is visible).
pub fn execution(venue: &VenueId, msg: &Message, symbol: Option<Symbol>) -> Option<Execution> {
    let raw = msg.get(tags::ORD_STATUS)?;
    let Some(status) = OrderStatus::from_fix(raw) else {
        tracing::warn!(%venue, ord_status = raw, exec_type = msg.get(tags::EXEC_TYPE), cl_ord_id = msg.get(tags::CL_ORD_ID),
            "execution report with an OrdStatus the gateway does not map: dropped");
        return None;
    };
    Some(Execution {
        venue: venue.clone(),
        cl_ord_id: msg.get(tags::CL_ORD_ID)?.to_string(),
        orig_cl_ord_id: msg.get(tags::ORIG_CL_ORD_ID).map(str::to_string),
        order_id: msg.get(tags::ORDER_ID).map(str::to_string),
        exec_id: msg.get(tags::EXEC_ID).map(str::to_string),
        status,
        symbol,
        side: match msg.get(tags::SIDE) {
            Some("1") => Some(Side::Buy),
            Some("2") => Some(Side::Sell),
            _ => None,
        },
        // An ack carries LastQty=0 and LastPx=0: no fill, so no quantity and no price.
        last_qty: decimal(msg.get(tags::LAST_QTY)).filter(|q| !q.is_zero()),
        last_px: decimal(msg.get(tags::LAST_PX)).filter(|p| !p.is_zero()),
        cum_qty: decimal(msg.get(tags::CUM_QTY)),
        leaves_qty: decimal(msg.get(tags::LEAVES_QTY)),
        // Venues send AvgPx=0 before any fill; that is "no price", not zero.
        avg_px: decimal(msg.get(tags::AVG_PX)).filter(|p| !p.is_zero()),
        text: msg.get(tags::TEXT).map(str::to_string),
        transact_time: msg.get(tags::TRANSACT_TIME).and_then(tolmach_fix::parse_utc_timestamp),
        settl_date: local_date(msg.get(tags::SETTL_DATE)),
        trade_date: local_date(msg.get(tags::TRADE_DATE)),
    })
}

/// An OrderCancelReject (35=9). CxlRejReason 1 ("unknown order") marks the order unknown.
pub fn cancel_reject(venue: &VenueId, msg: &Message) -> Option<CancelReject> {
    let reason = msg.get(tags::CXL_REJ_REASON).map(str::to_string);
    Some(CancelReject {
        venue: venue.clone(),
        cl_ord_id: msg.get(tags::CL_ORD_ID)?.to_string(),
        orig_cl_ord_id: msg.get(tags::ORIG_CL_ORD_ID).map(str::to_string),
        text: msg.get(tags::TEXT).map(str::to_string),
        order_unknown: reason.as_deref() == Some("1"),
        reason,
    })
}

pub fn fix_side(s: Side) -> &'static str {
    match s {
        Side::Buy => "1",
        Side::Sell => "2",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tolmach_fix::message_from_pipes;

    #[test]
    fn an_ack_has_no_fill_and_a_fill_keeps_its_dates() {
        let v = VenueId::new("x");
        let ack = message_from_pipes(
            "8=FIX.4.4|9=0|35=8|34=2|49=V|56=C|52=20261221-11:42:56.906|6=0|11=A1|14=0|17=E1|31=0|32=0|37=O1|39=0|150=0|151=1000|10=000|",
        );
        let x = execution(&v, &ack, None).unwrap();
        assert_eq!((x.status, x.last_qty, x.last_px, x.avg_px), (OrderStatus::New, None, None, None));
        let fill = message_from_pipes(
            "8=FIX.4.4|9=0|35=8|34=3|49=V|56=C|52=20261221-11:42:56.969|6=3.3|11=A1|14=1000|17=E2|31=3.3|32=1000|37=O1|39=2|64=20261223|75=20261221|150=F|151=0|10=000|",
        );
        let x = execution(&v, &fill, None).unwrap();
        assert_eq!(x.last_qty, Some(rust_decimal::Decimal::new(1000, 0)));
        assert_eq!(x.settl_date, NaiveDate::from_ymd_opt(2026, 12, 23));
        assert_eq!(x.trade_date, NaiveDate::from_ymd_opt(2026, 12, 21));
        let odd = message_from_pipes("8=FIX.4.4|9=0|35=8|34=4|49=V|56=C|11=A1|39=U|150=I|10=000|");
        assert!(execution(&v, &odd, None).is_none(), "an unmapped OrdStatus is dropped (and logged)");
    }

    #[test]
    fn a_cancel_reject_for_an_unknown_order_says_so() {
        let v = VenueId::new("x");
        let m = message_from_pipes(
            "8=FIX.4.4|9=0|35=9|34=5|49=V|56=C|11=K1|41=A1|39=8|102=1|434=1|58=Unknown order|10=000|",
        );
        let c = cancel_reject(&v, &m).unwrap();
        assert_eq!((c.cl_ord_id.as_str(), c.reason.as_deref(), c.order_unknown), ("K1", Some("1"), true));
        let m = message_from_pipes("8=FIX.4.4|9=0|35=9|34=6|49=V|56=C|11=K2|41=A1|39=2|102=0|434=1|10=000|");
        assert!(!cancel_reject(&v, &m).unwrap().order_unknown, "too late is not unknown");
    }
}
