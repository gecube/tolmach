//! Execution reports a venue replays after a failover. The successor starts from the lease's
//! `next_in_floor`, which lags by up to one renewal, and asks the venue for a resend; a venue
//! that resends execution reports (PossDup=Y) delivers again what the old leader already
//! processed. The scenario came from a TLA+ model of the session's sequence numbers across
//! failover.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Acceptor, AcceptorOpts, CutOff, KeepVenue, order, spec, updates, wait_for};
use rust_decimal::Decimal;
use tokio::sync::watch;
use tolmach_engine::coord::{LeaseTiming, MemoryCluster};
use tolmach_engine::{Hub, MemoryOrderStore, OrderRouter, OrderStore, Placed, SessionDriver};
use tolmach_model::order::OrderStatus;

/// Two replicas, one router each over one store (as two replicas share one database). The
/// leader places an order, the venue acks and fills it, the leader dies before its next
/// renewal; the successor's resend brings both reports again. The client must get each once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replayed_execution_reaches_the_client_once() {
    let (port, acceptor) = Acceptor::start(AcceptorOpts { replay_app: true, resend_delay: Duration::ZERO }, 1).await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let timing = LeaseTiming {
        duration: Duration::from_millis(1500),
        renew_every: Duration::from_millis(500),
        retry_every: Duration::from_millis(100),
    };
    let a = CutOff::new(cluster.member("a", None, timing), Duration::ZERO);
    let store: Arc<dyn OrderStore> = Arc::new(MemoryOrderStore::new());

    let (da, ha) = SessionDriver::new(spec(port), Arc::new(KeepVenue), hub.clone(), a.clone(), common::opts()).unwrap();
    let ra = OrderRouter::new(store.clone(), "a");
    ra.attach("test", ha.orders.clone().unwrap(), ha.order_events.subscribe(), ha.status.clone(), None);
    let mut ua = ra.subscribe();
    let (_stop_a, stop_a) = watch::channel(false);
    let task_a = tokio::spawn(da.run(stop_a));
    wait_for("a ready", Duration::from_secs(5), || ha.status.borrow().state == "ready").await;

    let (db, hb) =
        SessionDriver::new(spec(port), Arc::new(KeepVenue), hub, cluster.member("b", None, timing), common::opts())
            .unwrap();
    let rb = OrderRouter::new(store.clone(), "b");
    rb.attach("test", hb.orders.clone().unwrap(), hb.order_events.subscribe(), hb.status.clone(), None);
    let mut ub = rb.subscribe();
    let (_stop_b, stop_b) = watch::channel(false);
    tokio::spawn(db.run(stop_b));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hb.status.borrow().state, "standby");

    // One more renewal, then a's renewals fail: the floor in the lease stays before the order.
    tokio::time::sleep(Duration::from_millis(600)).await;
    a.cut();
    let Placed::Sent { cl_ord_id } = ra.place("alice", "c1", order()).await.unwrap() else { panic!() };
    let mut seen_a = Vec::new();
    wait_for("the fill at a", Duration::from_secs(3), || {
        seen_a.extend(updates(&mut ua));
        seen_a.iter().any(|v| v["type"] == "execution" && v["status"] == "filled")
    })
    .await;
    task_a.abort(); // a dies before its next renewal

    wait_for("b ready", Duration::from_secs(10), || hb.status.borrow().state == "ready").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let seen_b = updates(&mut ub);
    let exec_ids = |v: &[serde_json::Value]| -> Vec<String> {
        v.iter()
            .filter(|x| x["type"] == "execution" && x["cl_ord_id"] == cl_ord_id.as_str())
            .map(|x| x["exec_id"].as_str().unwrap().to_string())
            .collect()
    };
    let (ea, eb) = (exec_ids(&seen_a), exec_ids(&seen_b));
    assert_eq!(ea.len(), 2, "ack and fill published by a");
    assert!(acceptor.st.lock().unwrap().replayed >= 2, "b's resend covered both reports");
    let rec = store.by_client("alice", "c1").await.unwrap().unwrap();
    assert_eq!((rec.status, rec.cum_qty), (OrderStatus::Filled, Decimal::new(1000, 0)));
    let twice: Vec<_> = eb.iter().filter(|e| ea.contains(e)).collect();
    assert!(twice.is_empty(), "published to the client again after the failover: {twice:?}");
}
