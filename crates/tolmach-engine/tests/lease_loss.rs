//! Orders and the end of a leader term: a replica that has lost its lease must stop taking
//! orders at once, and nothing may wait in a driver's order channel without a session to send
//! it on. The scenarios came from a TLA+ model of the order path across leadership changes.

mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Acceptor, AcceptorOpts, CutOff, KeepVenue, order, spec, updates, wait_for};
use tokio::sync::watch;
use tolmach_engine::coord::{LeaseTiming, MemoryCluster};
use tolmach_engine::{
    Hub, MemoryOrderStore, OrderCommand, OrderRouter, OrderStore, Placed, ReplicaRole, SessionDriver,
};
use tolmach_model::order::{OrderEvent, OrderStatus};

fn timing() -> LeaseTiming {
    LeaseTiming {
        duration: Duration::from_millis(1000),
        renew_every: Duration::from_millis(200),
        retry_every: Duration::from_millis(100),
    }
}

/// The leader is cut off from the API server: its renewals fail, its fence runs out, it logs
/// out, and its next acquire attempt waits for the client's timeout. Meanwhile it must not
/// look like the ready leader to its router, and an order it acks must be sent or refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_lost_its_lease_stops_taking_orders() {
    let (port, acceptor) = Acceptor::start(AcceptorOpts { replay_app: false, resend_delay: Duration::ZERO }, 1).await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let a = CutOff::new(cluster.member("a", None, timing()), Duration::from_secs(3));
    let (da, ha) = SessionDriver::new(spec(port), Arc::new(KeepVenue), hub.clone(), a.clone(), common::opts()).unwrap();
    let store: Arc<dyn OrderStore> = Arc::new(MemoryOrderStore::new());
    let ra = OrderRouter::new(store.clone(), "a");
    ra.set_ack_timeout(Duration::from_millis(500));
    ra.attach("test", ha.orders.clone().unwrap(), ha.order_events.subscribe(), ha.status.clone(), None);
    let mut ups = ra.subscribe();
    let (_stop_a, stop) = watch::channel(false);
    tokio::spawn(da.run(stop));
    wait_for("a ready", Duration::from_secs(5), || ha.status.borrow().state == "ready").await;
    assert!(matches!(ra.place("alice", "c0", order()).await.unwrap(), Placed::Sent { .. }));
    wait_for("the venue books it", Duration::from_secs(3), || acceptor.st.lock().unwrap().orders.len() == 1).await;

    let (db, hb) =
        SessionDriver::new(spec(port), Arc::new(KeepVenue), hub, cluster.member("b", None, timing()), common::opts())
            .unwrap();
    let (_stop_b, stop_b) = watch::channel(false);
    tokio::spawn(db.run(stop_b));

    a.cut();
    wait_for("a logs out", Duration::from_secs(5), || acceptor.st.lock().unwrap().logouts >= 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let st = ha.status.borrow().clone();
    let placed = ra.place("alice", "c1", order()).await;

    wait_for("b ready", Duration::from_secs(10), || hb.status.borrow().state == "ready").await;
    tokio::time::sleep(Duration::from_secs(5)).await; // a's acquire fails; it stays a standby
    let booked = acceptor.st.lock().unwrap().orders.clone();
    let rec = store.by_client("alice", "c1").await.unwrap();
    let ups = updates(&mut ups);
    assert!(
        !(st.role == ReplicaRole::Leader && st.state == "ready"),
        "after the fence ran out the status still says leader and ready"
    );
    if let Ok(Placed::Sent { cl_ord_id }) = placed {
        let refused = rec.as_ref().is_some_and(|r| r.status == OrderStatus::Rejected);
        assert!(
            booked.contains(&cl_ord_id) || refused,
            "acked as sent, never reached the venue, never refused (record {:?}, updates {ups:?})",
            rec.map(|r| r.status)
        );
    }
}

/// The router checked the status (ready) and handed an order to the channel just as the term
/// ended. A standby never opens a connection, so the driver must answer it anyway.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_command_left_in_a_standby_channel_is_refused() {
    let (port, _acceptor) = Acceptor::start(AcceptorOpts { replay_app: false, resend_delay: Duration::ZERO }, 1).await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let (db, hb) = SessionDriver::new(
        spec(port),
        Arc::new(KeepVenue),
        hub.clone(),
        cluster.member("b", None, timing()),
        common::opts(),
    )
    .unwrap();
    let (_stop_b, stop_b) = watch::channel(false);
    tokio::spawn(db.run(stop_b));
    wait_for("b ready", Duration::from_secs(5), || hb.status.borrow().state == "ready").await;

    let (da, ha) =
        SessionDriver::new(spec(port), Arc::new(KeepVenue), hub, cluster.member("a", None, timing()), common::opts())
            .unwrap();
    let mut events = ha.order_events.subscribe();
    let (_stop_a, stop_a) = watch::channel(false);
    tokio::spawn(da.run(stop_a));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(ha.status.borrow().state, "standby");
    let mut o = order();
    o.cl_ord_id = "LATE-1".into();
    ha.orders.as_ref().unwrap().send(OrderCommand::New(o)).await.unwrap();
    let answer = tokio::time::timeout(Duration::from_secs(3), events.recv()).await;
    assert!(
        matches!(answer, Ok(Ok(OrderEvent::Rejected { ref cl_ord_id, .. })) if cl_ord_id.as_deref() == Some("LATE-1")),
        "the command waits in the channel unanswered: {answer:?}"
    );
}
