//! A failover right after a daily break that restarts sequence numbers. The leader resets its
//! numbers at the break; if it logs on in the new session before the lease records the new
//! epoch and then dies, its successor reads the old epoch, starts at 1 as well and is refused
//! by a venue that has already seen 1. The scenario came from a TLA+ model of the session's
//! sequence numbers across failover and the daily break.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::{Datelike, Timelike, Utc};
use common::{Acceptor, AcceptorOpts, CutOff, KeepVenue, spec, wait_for};
use tokio::sync::watch;
use tolmach_engine::coord::{LeaseTiming, MemoryCluster};
use tolmach_engine::{Hub, SessionDriver};
use tolmach_session::Schedule;
use tolmach_venue::{OrderAdapter, SessionParts, SessionSettings, Venue, VenueError};

/// [`KeepVenue`] with a schedule of our choosing.
struct BreakingVenue(Schedule);

impl Venue for BreakingVenue {
    fn id(&self) -> &'static str {
        "test"
    }
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut parts = KeepVenue.session(s)?;
        parts.schedule = self.0.clone();
        Ok(parts)
    }
    fn orders(&self, s: &SessionSettings) -> Result<Box<dyn OrderAdapter>, VenueError> {
        KeepVenue.orders(s)
    }
}

/// A one-second break three seconds from now, after which numbers restart. The leader's
/// renewals fail from just before the break ends, so it cannot write the new epoch; it dies
/// right after it logs on (or would). Its successor must log on without being refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successor_after_the_break_is_not_refused() {
    // The break must not straddle midnight.
    let secs = Utc::now().num_seconds_from_midnight();
    if secs > 86_390 {
        tokio::time::sleep(Duration::from_secs(u64::from(86_400 - secs) + 1)).await;
    }
    let start = Utc::now().with_nanosecond(0).unwrap() + chrono::Duration::seconds(3);
    let end = start + chrono::Duration::seconds(1);
    let schedule =
        Schedule::always().with_daily_break(start.time(), end.time(), &[start.weekday()]).resetting_at_break();
    let until = |t: chrono::DateTime<Utc>| tokio::time::sleep((t - Utc::now()).to_std().unwrap_or_default());

    let (port, acceptor) = Acceptor::start(AcceptorOpts { replay_app: false, resend_delay: Duration::ZERO }, 1).await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let timing = LeaseTiming {
        duration: Duration::from_millis(1500),
        renew_every: Duration::from_millis(300),
        retry_every: Duration::from_millis(100),
    };
    let a = CutOff::new(cluster.member("a", None, timing), Duration::ZERO);
    let (da, ha) = SessionDriver::new(
        spec(port),
        Arc::new(BreakingVenue(schedule.clone())),
        hub.clone(),
        a.clone(),
        common::opts(),
    )
    .unwrap();
    let (_stop_a, stop_a) = watch::channel(false);
    let task_a = tokio::spawn(da.run(stop_a));
    wait_for("a ready", Duration::from_secs(5), || ha.status.borrow().state == "ready").await;
    let (db, hb) = SessionDriver::new(
        spec(port),
        Arc::new(BreakingVenue(schedule)),
        hub,
        cluster.member("b", None, timing),
        common::opts(),
    )
    .unwrap();
    let (_stop_b, stop_b) = watch::channel(false);
    tokio::spawn(db.run(stop_b));

    until(start).await;
    acceptor.reset(); // the venue's break: connections closed, numbers restart
    until(end - chrono::Duration::milliseconds(150)).await;
    a.cut();
    // a's Logon in the new session, or a second and a half.
    let t0 = Instant::now();
    while t0.elapsed() < Duration::from_millis(1500) {
        if acceptor.st.lock().unwrap().accepted.iter().any(|(_, resets)| *resets == 1) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    task_a.abort();
    wait_for("b ready", Duration::from_secs(10), || hb.status.borrow().state == "ready").await;
    let (accepted, refused_low) = {
        let st = acceptor.st.lock().unwrap();
        (st.accepted.clone(), st.refused_low)
    };
    assert_eq!(refused_low, 0, "the successor's Logon was refused as too low; Logons accepted: {accepted:?}");
}
