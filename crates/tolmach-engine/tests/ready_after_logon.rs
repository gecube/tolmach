//! An order sent the moment a session is ready, when our MsgSeqNum is ahead of what the venue
//! expects: the venue answers our Logon, then asks for a resend, and our GapFill must not
//! cover the order. The scenario came from a TLA+ model of the session's sequence numbers
//! across reconnects and failover.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Acceptor, AcceptorOpts, KeepVenue, order, spec, updates, wait_for};
use tokio::sync::watch;
use tolmach_engine::coord::{LeaseTiming, MemoryCluster};
use tolmach_engine::{Coordinator, Hub, LeaseState, MemoryOrderStore, OrderRouter, OrderStore, Placed, SessionDriver};

struct Outcome {
    /// ClOrdIDs the venue processed, and those it skipped under our GapFill.
    booked: Vec<String>,
    skipped: Vec<String>,
    placed: Placed,
    updates: Vec<serde_json::Value>,
}

async fn place_at_ready(resend_delay: Duration) -> Outcome {
    // The venue last processed 4 from us; the lease says we send from 10 on.
    let (port, acceptor) = Acceptor::start(AcceptorOpts { replay_app: true, resend_delay }, 5).await;
    let cluster = MemoryCluster::new();
    let a = cluster.member("a", None, LeaseTiming::default());
    assert!(a.try_acquire("test-oe").await.unwrap().is_some());
    a.renew("test-oe", &LeaseState { epoch: None, next_in_floor: 1, next_out_ceiling: 10 }).await.unwrap();

    let (driver, handle) =
        SessionDriver::new(spec(port), Arc::new(KeepVenue), Hub::new(64), a, common::opts()).unwrap();
    let store: Arc<dyn OrderStore> = Arc::new(MemoryOrderStore::new());
    let router = OrderRouter::new(store, "a");
    router.set_ack_timeout(Duration::from_millis(1000));
    router.attach("test", handle.orders.clone().unwrap(), handle.order_events.subscribe(), handle.status.clone(), None);
    let mut ups = router.subscribe();
    let (_stop, stop) = watch::channel(false);
    tokio::spawn(driver.run(stop));
    wait_for("ready", Duration::from_secs(5), || handle.status.borrow().state == "ready").await;
    let placed = router.place("alice", "c1", order()).await.unwrap();
    tokio::time::sleep(resend_delay + Duration::from_millis(1500)).await;
    let st = acceptor.st.lock().unwrap();
    Outcome { booked: st.orders.clone(), skipped: st.skipped.clone(), placed, updates: updates(&mut ups) }
}

/// The venue's ResendRequest arrives in a later read than its Logon.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_sent_as_soon_as_ready_reaches_the_venue() {
    let o = place_at_ready(Duration::from_millis(300)).await;
    let Placed::Sent { cl_ord_id } = o.placed else { panic!("{:?}", o.placed) };
    let rejected = o.updates.iter().any(|u| u["type"] == "rejected");
    assert!(
        o.booked.contains(&cl_ord_id) || rejected,
        "acked, never booked (skipped under our GapFill: {}), never rejected; updates {:?}",
        o.skipped.contains(&cl_ord_id),
        o.updates
    );
}

/// The venue writes its Logon and ResendRequest together: both are read at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_order_after_back_to_back_logon_and_resend_request_reaches_the_venue() {
    let o = place_at_ready(Duration::ZERO).await;
    assert!(o.skipped.is_empty(), "skipped: {:?}", o.skipped);
    assert_eq!(o.booked.len(), 1);
}
