//! Standby replicas relay the leader's feed, so clients can connect to any replica.
//!
//! The leader of a session advertises its address with the lease. A follower subscribes to
//! the leader's WebSocket like any client and republishes into its own hub. When the
//! follower becomes leader it stops relaying and its own session takes over the topics.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message;
use tolmach_engine::hub::FeedStatus;
use tolmach_engine::{Hub, ReplicaRole, SessionStatus};
use tolmach_model::md::{Level, Quote};
use tolmach_model::{InstrumentKey, Symbol, VenueId};
use tracing::{info, warn};

#[derive(Deserialize)]
struct QuoteWire {
    #[serde(rename = "type")]
    kind: String,
    venue: String,
    symbol: String,
    bid: Option<rust_decimal::Decimal>,
    bid_size: Option<rust_decimal::Decimal>,
    ask: Option<rust_decimal::Decimal>,
    ask_size: Option<rust_decimal::Decimal>,
    tradable: bool,
    #[serde(default)]
    bids: Vec<Level>,
    #[serde(default)]
    asks: Vec<Level>,
    venue_time: Option<chrono::DateTime<chrono::Utc>>,
    recv_time: chrono::DateTime<chrono::Utc>,
}

impl QuoteWire {
    fn into_quote(self) -> Quote {
        Quote {
            key: InstrumentKey { venue: VenueId(self.venue), symbol: Symbol(self.symbol) },
            // The best levels come with their details from the depth when it is there.
            bid: self.bids.first().cloned().or_else(|| self.bid.map(|price| Level::new(price, self.bid_size))),
            ask: self.asks.first().cloned().or_else(|| self.ask.map(|price| Level::new(price, self.ask_size))),
            bids: self.bids,
            asks: self.asks,
            tradable: self.tradable,
            venue_time: self.venue_time,
            // Keep the leader's decode time: clients measure the real path.
            recv_time: self.recv_time,
        }
    }
}

/// Resolves once this replica should stop relaying from `target`: it became the leader, the
/// lease names another leader, or the status channel closed.
pub(crate) async fn leader_moved(status: &mut watch::Receiver<SessionStatus>, target: &str) {
    loop {
        if status.changed().await.is_err() {
            return;
        }
        let s = status.borrow();
        if s.role == ReplicaRole::Leader || s.leader_address.as_deref() != Some(target) {
            return;
        }
    }
}

pub async fn run(
    keys: Vec<InstrumentKey>,
    mut status: watch::Receiver<SessionStatus>,
    hub: Arc<Hub>,
    me: Option<String>,
    token: Option<String>,
    tls: Option<crate::tls::ClientTls>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        let (role, addr, session, venue) = {
            let s = status.borrow_and_update();
            (s.role, s.leader_address.clone(), s.session.clone(), s.venue.clone())
        };
        let target = match (role, addr) {
            (ReplicaRole::Follower, Some(a)) if Some(&a) != me.as_ref() => a,
            _ => {
                tokio::select! {
                    _ = status.changed() => continue,
                    _ = shutdown.changed() => return,
                }
            }
        };
        let url = format!("{}://{target}/ws", if tls.is_some() { "wss" } else { "ws" });
        info!(%session, %url, "relaying from leader");
        // A leader that is going away may still be in the lease when we dial it, and a pod IP
        // that is gone answers nothing: the dial would wait out its timeout while a new leader
        // is already serving. Give up on it as soon as the lease names someone else.
        let connected = tokio::select! {
            r = crate::tls::connect(&url, token.as_deref(), tls.as_ref()) => r,
            _ = leader_moved(&mut status, &target) => {
                info!(%session, %url, "the leader changed while connecting; dialling the new one");
                continue;
            }
            _ = shutdown.changed() => return,
        };
        match connected {
            Err(e) => warn!(%session, %url, error = %e, "relay connect failed"),
            Ok(mut ws) => {
                let sub = serde_json::json!({"op":"subscribe","keys": keys.iter().map(|k| k.to_string()).collect::<Vec<_>>()});
                if ws.send(Message::Text(sub.to_string().into())).await.is_ok() {
                    let status_live = |live: bool| FeedStatus {
                        session: session.clone(),
                        venue: venue.clone(),
                        state: if live { "live" } else { "down" }.into(),
                        role: "follower".into(),
                    };
                    // Live as the leader's own feed is: it sends its feed statuses first, then
                    // on every change. A leader whose venue session is down sends no quotes,
                    // and an open WebSocket to it says nothing about the feed.
                    loop {
                        tokio::select! {
                            m = ws.next() => {
                                let Some(Ok(Message::Text(t))) = m else {
                                    if matches!(m, Some(Ok(Message::Ping(_)) | Ok(Message::Pong(_)))) { continue }
                                    break;
                                };
                                if let Ok(q) = serde_json::from_str::<QuoteWire>(t.as_str())
                                    && q.kind == "quote" {
                                        hub.publish(q.into_quote());
                                    } else if let Ok(v) = serde_json::from_str::<serde_json::Value>(t.as_str())
                                    && v["type"] == "status"
                                    && v["feed"]["session"] == session.as_str() {
                                        hub.set_status(status_live(v["feed"]["state"] == "live"));
                                    }
                            }
                            _ = leader_moved(&mut status, &target) => break,
                            _ = shutdown.changed() => return,
                        }
                    }
                    if status.borrow().role != ReplicaRole::Leader {
                        hub.set_status(status_live(false));
                    }
                }
            }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            _ = shutdown.changed() => return,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    fn follower_of(addr: &str) -> SessionStatus {
        SessionStatus {
            session: "md".into(),
            venue: "lmax".into(),
            role: ReplicaRole::Follower,
            state: "standby".into(),
            leader: Some("old".into()),
            leader_address: Some(addr.into()),
            last_error: None,
            next_in: 0,
            next_out: 0,
            ready_since: None,
            quotes: 0,
        }
    }

    #[tokio::test]
    async fn a_dial_to_a_silent_leader_gives_way_to_the_new_one() {
        // The leader that is going away: the kernel accepts the TCP connection from the
        // backlog, and nothing ever answers the upgrade, like a pod in its last seconds.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let silent_addr = silent.local_addr().unwrap().to_string();
        let next = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let next_addr = next.local_addr().unwrap().to_string();

        let (status_tx, status) = watch::channel(follower_of(&silent_addr));
        let (_stop_tx, stop) = watch::channel(false);
        tokio::spawn(run(vec![], status, Hub::new(16), Some("me:1".into()), None, None, stop));
        tokio::time::sleep(Duration::from_millis(300)).await;

        // The lease moves on while the relay is still waiting for the old leader.
        let moved = std::time::Instant::now();
        status_tx.send_modify(|s| {
            s.leader = Some("new".into());
            s.leader_address = Some(next_addr.clone());
        });
        tokio::time::timeout(Duration::from_secs(3), next.accept())
            .await
            .expect("the relay dials the new leader without waiting out the old dial")
            .unwrap();
        assert!(moved.elapsed() < Duration::from_secs(2));
        drop(silent);
    }

    /// A leader whose venue session is down sends its feed status (down) and no quotes. The
    /// standby's relayed feed must not say live just because the WebSocket is up.
    #[tokio::test]
    async fn a_relayed_feed_follows_the_leaders_status() {
        let leader = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = leader.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            let (sock, _) = leader.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(sock).await.unwrap();
            let _subscribe = ws.next().await;
            let down = r#"{"type":"status","feed":{"session":"md","venue":"lmax","state":"down","role":"leader"}}"#;
            ws.send(Message::Text(down.into())).await.unwrap();
            tokio::time::sleep(Duration::from_secs(10)).await; // open, silent
        });
        let (_status_tx, status) = watch::channel(follower_of(&addr));
        let (_stop_tx, stop) = watch::channel(false);
        let hub = Hub::new(16);
        tokio::spawn(run(vec![], status, hub.clone(), Some("me:1".into()), None, None, stop));
        tokio::time::sleep(Duration::from_millis(500)).await;
        let feeds = hub.status_snapshot();
        assert!(feeds.iter().all(|f| f.state != "live"), "the standby says live while the leader is down: {feeds:?}");
    }
}
