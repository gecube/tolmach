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
    venue_time: Option<chrono::DateTime<chrono::Utc>>,
    recv_time: chrono::DateTime<chrono::Utc>,
}

impl QuoteWire {
    fn into_quote(self) -> Quote {
        Quote {
            key: InstrumentKey { venue: VenueId(self.venue), symbol: Symbol(self.symbol) },
            bid: self.bid.map(|price| Level { price, size: self.bid_size }),
            ask: self.ask.map(|price| Level { price, size: self.ask_size }),
            tradable: self.tradable,
            venue_time: self.venue_time,
            // Keep the leader's decode time: clients measure the real path.
            recv_time: self.recv_time,
        }
    }
}

pub async fn run(
    keys: Vec<InstrumentKey>,
    mut status: watch::Receiver<SessionStatus>,
    hub: Arc<Hub>,
    me: Option<String>,
    token: Option<String>,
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
        let url = format!("ws://{target}/ws");
        info!(%session, %url, "relaying from leader");
        let mut req = match tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(url.as_str())
        {
            Ok(r) => r,
            Err(e) => {
                warn!(%url, error = %e, "bad relay url");
                return;
            }
        };
        if let Some(t) = &token
            && let Ok(v) = format!("Bearer {t}").parse()
        {
            req.headers_mut().insert("authorization", v);
        }
        match tokio_tungstenite::connect_async(req).await {
            Err(e) => warn!(%session, %url, error = %e, "relay connect failed"),
            Ok((mut ws, _)) => {
                let sub = serde_json::json!({"op":"subscribe","keys": keys.iter().map(|k| k.to_string()).collect::<Vec<_>>()});
                if ws.send(Message::Text(sub.to_string().into())).await.is_ok() {
                    let status_live = |live: bool| FeedStatus {
                        session: session.clone(),
                        venue: venue.clone(),
                        state: if live { "live" } else { "down" }.into(),
                        role: "follower".into(),
                    };
                    hub.set_status(status_live(true));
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
                                    }
                            }
                            r = status.changed() => {
                                if r.is_err() || status.borrow().role == ReplicaRole::Leader || status.borrow().leader_address.as_deref() != Some(target.as_str()) {
                                    break;
                                }
                            }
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
