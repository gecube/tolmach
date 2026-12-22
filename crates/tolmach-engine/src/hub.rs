//! Quote fan-out.
//!
//! One topic per (venue, symbol): the latest update plus a broadcast channel. Publishing is
//! O(1) whatever the number of subscribers: the update is serialised to JSON once and the
//! same bytes go to every client. A subscriber that falls behind skips to the latest
//! update (conflation) instead of slowing the publisher or the other subscribers.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use bytes::Bytes;
use serde::Serialize;
use tokio::sync::{broadcast, watch};
use tolmach_model::InstrumentKey;
use tolmach_model::md::Quote;

/// A published quote: the value and its wire form.
#[derive(Debug)]
pub struct QuoteUpdate {
    pub quote: Quote,
    /// `{"type":"quote",...}`, ready to send.
    pub json: Bytes,
    /// Hub-wide sequence number, increasing.
    pub seq: u64,
}

#[derive(Serialize)]
struct QuoteJson<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    venue: &'a str,
    symbol: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    bid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bid_size: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ask: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ask_size: Option<String>,
    tradable: bool,
    /// Depth, best first: `{"price","size","min_size","quote_ref","tradable"}` per level.
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    bids: &'a [tolmach_model::md::Level],
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    asks: &'a [tolmach_model::md::Level],
    #[serde(skip_serializing_if = "Option::is_none")]
    venue_time: Option<String>,
    recv_time: String,
    seq: u64,
}

pub fn quote_json(q: &Quote, seq: u64) -> Bytes {
    let ts = |t: chrono::DateTime<chrono::Utc>| t.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    let j = QuoteJson {
        kind: "quote",
        venue: q.key.venue.as_str(),
        symbol: q.key.symbol.as_str(),
        bid: q.bid.as_ref().map(|l| l.price.to_string()),
        bid_size: q.bid.as_ref().and_then(|l| l.size).map(|s| s.to_string()),
        ask: q.ask.as_ref().map(|l| l.price.to_string()),
        ask_size: q.ask.as_ref().and_then(|l| l.size).map(|s| s.to_string()),
        tradable: q.tradable,
        bids: &q.bids,
        asks: &q.asks,
        venue_time: q.venue_time.map(ts),
        recv_time: ts(q.recv_time),
        seq,
    };
    Bytes::from(serde_json::to_vec(&j).expect("quote serialises"))
}

/// The latest update (if any) and the live stream for one instrument.
pub type Subscription = (Option<Arc<QuoteUpdate>>, broadcast::Receiver<Arc<QuoteUpdate>>);

/// Feed state per venue session, for clients and readiness.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct FeedStatus {
    pub session: String,
    pub venue: String,
    /// `live`: quotes flowing from our own session or a relay; `down`: stale.
    pub state: String,
    /// `leader`, `follower` or `single`.
    pub role: String,
}

struct Topic {
    tx: broadcast::Sender<Arc<QuoteUpdate>>,
    latest: RwLock<Option<Arc<QuoteUpdate>>>,
    published: AtomicU64,
}

/// One instrument's quote count and the time its latest quote was received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstrumentStats {
    pub key: InstrumentKey,
    pub quotes: u64,
    pub last_recv: Option<chrono::DateTime<chrono::Utc>>,
}

pub struct Hub {
    topics: RwLock<HashMap<InstrumentKey, Arc<Topic>>>,
    seq: AtomicU64,
    published: AtomicU64,
    capacity: usize,
    status: watch::Sender<HashMap<String, FeedStatus>>,
}

impl Hub {
    /// `capacity`: updates a subscriber may lag before it is conflated.
    pub fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            topics: RwLock::new(HashMap::new()),
            seq: AtomicU64::new(0),
            published: AtomicU64::new(0),
            capacity,
            status: watch::channel(HashMap::new()).0,
        })
    }

    /// Declares an instrument so clients can subscribe before its first quote.
    pub fn declare(&self, key: InstrumentKey) {
        self.topic(&key);
    }

    fn topic(&self, key: &InstrumentKey) -> Arc<Topic> {
        if let Some(t) = self.topics.read().unwrap().get(key) {
            return t.clone();
        }
        let mut w = self.topics.write().unwrap();
        w.entry(key.clone())
            .or_insert_with(|| {
                Arc::new(Topic {
                    tx: broadcast::channel(self.capacity).0,
                    latest: RwLock::new(None),
                    published: AtomicU64::new(0),
                })
            })
            .clone()
    }

    pub fn publish(&self, quote: Quote) -> Arc<QuoteUpdate> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let json = quote_json(&quote, seq);
        let topic = self.topic(&quote.key);
        let update = Arc::new(QuoteUpdate { quote, json, seq });
        *topic.latest.write().unwrap() = Some(update.clone());
        let _ = topic.tx.send(update.clone());
        topic.published.fetch_add(1, Ordering::Relaxed);
        self.published.fetch_add(1, Ordering::Relaxed);
        update
    }

    /// Subscribes to one instrument: the latest value (if any) and the live stream.
    /// `None` when the instrument is unknown to this hub.
    pub fn subscribe(&self, key: &InstrumentKey) -> Option<Subscription> {
        let topic = self.topics.read().unwrap().get(key)?.clone();
        let rx = topic.tx.subscribe();
        let latest = topic.latest.read().unwrap().clone();
        Some((latest, rx))
    }

    pub fn latest(&self, key: &InstrumentKey) -> Option<Arc<QuoteUpdate>> {
        self.topics.read().unwrap().get(key).and_then(|t| t.latest.read().unwrap().clone())
    }

    pub fn keys(&self) -> Vec<InstrumentKey> {
        let mut k: Vec<_> = self.topics.read().unwrap().keys().cloned().collect();
        k.sort();
        k
    }

    pub fn subscribers(&self) -> usize {
        self.topics.read().unwrap().values().map(|t| t.tx.receiver_count()).sum()
    }

    pub fn published_total(&self) -> u64 {
        self.published.load(Ordering::Relaxed)
    }

    /// Per instrument, sorted by key: quotes published and when the latest was received.
    /// Declared instruments without a quote yet are listed with none.
    pub fn instrument_stats(&self) -> Vec<InstrumentStats> {
        let mut v: Vec<_> = self
            .topics
            .read()
            .unwrap()
            .iter()
            .map(|(k, t)| InstrumentStats {
                key: k.clone(),
                quotes: t.published.load(Ordering::Relaxed),
                last_recv: t.latest.read().unwrap().as_ref().map(|u| u.quote.recv_time),
            })
            .collect();
        v.sort_by(|a, b| a.key.cmp(&b.key));
        v
    }

    pub fn set_status(&self, s: FeedStatus) {
        self.status.send_if_modified(|m| {
            if m.get(&s.session) == Some(&s) {
                return false;
            }
            m.insert(s.session.clone(), s);
            true
        });
    }

    pub fn status(&self) -> watch::Receiver<HashMap<String, FeedStatus>> {
        self.status.subscribe()
    }

    pub fn status_snapshot(&self) -> Vec<FeedStatus> {
        let mut v: Vec<_> = self.status.borrow().values().cloned().collect();
        v.sort_by(|a, b| a.session.cmp(&b.session));
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use rust_decimal::Decimal;
    use tolmach_model::md::Level;

    fn q(px: i64) -> Quote {
        Quote {
            key: InstrumentKey::new("lmax", "EUR/USD"),
            bid: Some(Level::new(Decimal::new(px, 5), None)),
            ask: None,
            bids: vec![],
            asks: vec![],
            tradable: true,
            venue_time: None,
            recv_time: Utc::now(),
        }
    }

    #[test]
    fn depth_and_level_details_are_serialised() {
        let mut lvl = Level::new(Decimal::new(108540, 5), Some(Decimal::new(1_000_000, 0)));
        lvl.min_size = Some(Decimal::new(1000, 0));
        lvl.quote_ref = Some("B0".into());
        let mut b = lvl.clone();
        b.tradable = false;
        b.quote_ref = Some("B1".into());
        let quote =
            Quote::from_depth(InstrumentKey::new("lmax", "EUR/USD"), vec![lvl, b], vec![], true, None, Utc::now());
        let v: serde_json::Value = serde_json::from_slice(&quote_json(&quote, 7)).unwrap();
        assert_eq!(v["bid"], "1.08540");
        assert_eq!(v["bids"][0]["min_size"], "1000");
        assert_eq!(v["bids"][0]["quote_ref"], "B0");
        assert!(v["bids"][0].get("tradable").is_none(), "tradable is the default");
        assert_eq!(v["bids"][1]["tradable"], false);
        assert!(v.get("asks").is_none(), "empty sides are left out");
    }

    #[test]
    fn stats_per_instrument() {
        let hub = Hub::new(4);
        hub.declare(InstrumentKey::new("lmax", "GBP/USD"));
        hub.publish(q(106767));
        let last = hub.publish(q(106768)).quote.recv_time;
        let s = hub.instrument_stats();
        assert_eq!(s.len(), 2);
        assert_eq!(
            s[0],
            InstrumentStats { key: InstrumentKey::new("lmax", "EUR/USD"), quotes: 2, last_recv: Some(last) }
        );
        assert_eq!(s[1], InstrumentStats { key: InstrumentKey::new("lmax", "GBP/USD"), quotes: 0, last_recv: None });
    }

    #[tokio::test]
    async fn late_subscriber_gets_latest_then_stream() {
        let hub = Hub::new(4);
        hub.declare(InstrumentKey::new("lmax", "EUR/USD"));
        hub.publish(q(106767));
        let (latest, mut rx) = hub.subscribe(&InstrumentKey::new("lmax", "EUR/USD")).unwrap();
        assert!(std::str::from_utf8(&latest.unwrap().json).unwrap().contains(r#""bid":"1.06767""#));
        hub.publish(q(106768));
        assert_eq!(rx.recv().await.unwrap().quote.bid.as_ref().unwrap().price, Decimal::new(106768, 5));
        assert!(hub.subscribe(&InstrumentKey::new("lmax", "XAU/USD")).is_none());
    }

    #[tokio::test]
    async fn slow_subscriber_is_conflated_not_blocking() {
        let hub = Hub::new(4);
        hub.declare(InstrumentKey::new("lmax", "EUR/USD"));
        let (_, mut rx) = hub.subscribe(&InstrumentKey::new("lmax", "EUR/USD")).unwrap();
        for i in 0..100 {
            hub.publish(q(100000 + i));
        }
        assert!(matches!(rx.recv().await, Err(broadcast::error::RecvError::Lagged(_))));
        // After the lag the subscriber reads the newest updates; the hub never waited.
        let latest = hub.latest(&InstrumentKey::new("lmax", "EUR/USD")).unwrap();
        assert_eq!(latest.quote.bid.as_ref().unwrap().price, Decimal::new(100099, 5));
        assert_eq!(hub.published_total(), 100);
    }
}
