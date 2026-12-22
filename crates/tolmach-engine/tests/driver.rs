//! End-to-end: drivers against a scripted FIX acceptor over real TCP.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tolmach_engine::coord::{CoordError, LeaderInfo, LeaseTiming, MemoryCluster};
use tolmach_engine::driver::DriverOptions;
use tolmach_engine::{Coordinator, Endpoint, Hub, LeaseState, LocalCoordinator, SessionDriver, SessionSpec};
use tolmach_fix::{DecodeOptions, Decoder, EncodeOptions, OutMsg, encode};
use tolmach_model::md::MdEvent;
use tolmach_model::{InstrumentKey, Symbol, VenueId};
use tolmach_session::{NoHooks, Schedule, SessionConfig};
use tolmach_venue::util::{self, ReqIds};
use tolmach_venue::{Capabilities, MarketDataAdapter, Message, Role, SessionParts, SessionSettings, Venue, VenueError};

// ---------- a minimal venue plugin ----------

struct TestVenue;

impl Venue for TestVenue {
    fn id(&self) -> &'static str {
        "test"
    }
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut config = SessionConfig::new("FIX.4.4", &s.sender_comp_id, &s.target_comp_id);
        config.reset_on_logon = true;
        config.heartbeat = Duration::from_secs(1);
        Ok(SessionParts {
            config,
            hooks: Arc::new(NoHooks),
            schedule: Schedule::always(),
            capabilities: Capabilities { concurrent_sessions: false, resend: true },
        })
    }
    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        Ok(Box::new(TestMd { venue: s.venue.clone(), subscribed: vec![], ids: ReqIds::new("t") }))
    }
}

struct TestMd {
    venue: VenueId,
    subscribed: Vec<Symbol>,
    ids: ReqIds,
}

impl MarketDataAdapter for TestMd {
    fn subscribe(&mut self, symbols: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        Ok(symbols
            .iter()
            .map(|s| {
                if !self.subscribed.contains(s) {
                    self.subscribed.push(s.clone());
                }
                OutMsg::new("V").with(262, self.ids.issue(s)).with(263, 1).with(146, 1).with(55, s)
            })
            .collect())
    }
    fn unsubscribe(&mut self, _: &[Symbol]) -> Result<Vec<OutMsg>, VenueError> {
        Ok(vec![])
    }
    fn resubscribe_all(&mut self) -> Result<Vec<OutMsg>, VenueError> {
        let s = self.subscribed.clone();
        self.subscribe(&s)
    }
    fn on_message(&mut self, msg: &Message, recv_time: chrono::DateTime<Utc>) -> Vec<MdEvent> {
        if msg.msg_type() != "W" {
            return vec![];
        }
        let mut book = tolmach_model::book::Book::new();
        util::apply_entries(&mut book, "W", &util::md_entries(msg));
        let sym = Symbol::new(msg.get(55).unwrap());
        vec![MdEvent::Quote(util::quote_from_book(&self.venue, &sym, &book, 1, true, None, recv_time))]
    }
    fn reset(&mut self) {
        self.ids.clear();
    }
    fn symbols(&self) -> Vec<Symbol> {
        self.subscribed.clone()
    }
}

// ---------- a scripted acceptor that, like real venues, refuses a second logon ----------

#[derive(Default)]
struct AcceptorStats {
    logons: AtomicUsize,
    refused: AtomicUsize,
    active: Mutex<Option<u64>>,
    logouts: AtomicUsize,
}

async fn acceptor() -> (u16, Arc<AcceptorStats>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stats = Arc::new(AcceptorStats::default());
    let st = stats.clone();
    tokio::spawn(async move {
        let mut conn_id = 0u64;
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            conn_id += 1;
            tokio::spawn(serve(sock, conn_id, st.clone()));
        }
    });
    (port, stats)
}

async fn serve(sock: tokio::net::TcpStream, id: u64, st: Arc<AcceptorStats>) {
    let (mut rd, wr) = sock.into_split();
    let wr = Arc::new(tokio::sync::Mutex::new(wr));
    let seq = Arc::new(AtomicUsize::new(1));
    let send = {
        let wr = wr.clone();
        let seq = seq.clone();
        move |m: OutMsg| {
            let wr = wr.clone();
            let n = seq.fetch_add(1, Ordering::SeqCst);
            async move {
                let header = vec![
                    (49, b"VENUE".to_vec()),
                    (56, b"CLIENT".to_vec()),
                    (34, n.to_string().into_bytes()),
                    (52, tolmach_fix::format_utc_timestamp(Utc::now(), Default::default()).into_bytes()),
                ];
                let bytes = encode("FIX.4.4", &header, &m, &EncodeOptions::default());
                let _ = wr.lock().await.write_all(&bytes).await;
            }
        }
    };
    let mut dec = Decoder::new(DecodeOptions::default());
    let mut logged_on = false;
    let mut buf = vec![0u8; 4096];
    loop {
        let n = match rd.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        dec.feed(&buf[..n]);
        while let Ok(Some(m)) = dec.next_message() {
            match m.msg_type() {
                "A" => {
                    let refused = {
                        let mut active = st.active.lock().unwrap();
                        let busy = active.is_some();
                        if !busy {
                            *active = Some(id);
                        }
                        busy
                    };
                    if refused {
                        st.refused.fetch_add(1, Ordering::SeqCst);
                        send(OutMsg::new("5").with(58, "already logged on")).await;
                        return;
                    }
                    logged_on = true;
                    st.logons.fetch_add(1, Ordering::SeqCst);
                    send(OutMsg::new("A").with(98, 0).with(108, 1).with(141, "Y")).await;
                }
                "V" => {
                    let sym = m.get(55).unwrap().to_string();
                    let send = send.clone();
                    tokio::spawn(async move {
                        for i in 0..100_000u64 {
                            let px = format!("1.{:05}", 6000 + (i % 1000));
                            send(
                                OutMsg::new("W")
                                    .with(55, &sym)
                                    .with(268, 2)
                                    .with(269, 0)
                                    .with(270, &px)
                                    .with(271, 1)
                                    .with(269, 1)
                                    .with(270, "1.70000")
                                    .with(271, 1),
                            )
                            .await;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    });
                }
                "1" => send(OutMsg::new("0").with(112, m.get(112).unwrap_or(""))).await,
                "5" => {
                    st.logouts.fetch_add(1, Ordering::SeqCst);
                    send(OutMsg::new("5")).await;
                }
                _ => {}
            }
        }
    }
    if logged_on {
        let mut active = st.active.lock().unwrap();
        if *active == Some(id) {
            *active = None;
        }
    }
}

// ---------- helpers ----------

fn spec(port: u16) -> SessionSpec {
    SessionSpec {
        name: "test-md".into(),
        endpoint: Endpoint { host: "127.0.0.1".into(), port, tls: false, sni: None },
        settings: SessionSettings {
            venue: VenueId::new("test"),
            role: Role::MarketData,
            sender_comp_id: "CLIENT".into(),
            target_comp_id: "VENUE".into(),
            heartbeat: None,
            credentials: BTreeMap::new(),
            options: BTreeMap::new(),
            instruments: vec![],
        },
        symbols: vec![Symbol::new("EUR/USD")],
    }
}

fn opts() -> DriverOptions {
    DriverOptions {
        tick: Duration::from_millis(20),
        backoff_min: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        connect_timeout: Duration::from_secs(1),
        hang_after: Duration::from_secs(2),
        handover_after: Duration::from_secs(30),
        ..Default::default()
    }
}

async fn wait_for(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) -> Duration {
    let t0 = Instant::now();
    while !f() {
        assert!(t0.elapsed() < timeout, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    t0.elapsed()
}

fn key() -> InstrumentKey {
    InstrumentKey::new("test", "EUR/USD")
}

// ---------- tests ----------

/// The test venue with a one-second daily break two seconds from now, after which sequence
/// numbers restart: the shape of a spot FX venue's 17:00 New York break.
struct BreakingVenue(Schedule);

impl BreakingVenue {
    fn soon() -> Self {
        use chrono::{Datelike, Timelike};
        let start = Utc::now().with_nanosecond(0).unwrap() + chrono::Duration::seconds(2);
        let end = start + chrono::Duration::seconds(1);
        let day = start.weekday();
        Self(Schedule::always().with_daily_break(start.time(), end.time(), &[day]).resetting_at_break())
    }
}

impl Venue for BreakingVenue {
    fn id(&self) -> &'static str {
        "test"
    }
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut parts = TestVenue.session(s)?;
        parts.schedule = self.0.clone();
        Ok(parts)
    }
    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        TestVenue.market_data(s)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_daily_break_is_counted_as_a_scheduled_disconnect_and_a_reset() {
    use chrono::Timelike;
    // The break must not straddle midnight.
    let secs = Utc::now().num_seconds_from_midnight();
    if secs > 86_390 {
        tokio::time::sleep(Duration::from_secs(u64::from(86_400 - secs) + 1)).await;
    }
    let (port, _) = acceptor().await;
    let hub = Hub::new(64);
    let (driver, handle) = SessionDriver::new(
        spec(port),
        Arc::new(BreakingVenue::soon()),
        hub.clone(),
        LocalCoordinator::new("solo"),
        opts(),
    )
    .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(driver.run(stop_rx));
    let c = handle.counters.clone();
    wait_for("logged on twice", Duration::from_secs(10), || c.logons.load(Ordering::SeqCst) >= 2).await;
    wait_for("ready after the break", Duration::from_secs(5), || handle.status.borrow().state == "ready").await;
    stop_tx.send(true).unwrap();
    task.await.unwrap();

    assert_eq!(c.seq_resets.load(Ordering::SeqCst), 1, "the break began a new FIX session");
    let ended: Vec<_> = c.disconnects().filter(|(_, n)| *n > 0).collect();
    assert_eq!(ended, [("schedule", 1), ("shutdown", 1)]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_replica_streams_quotes_and_logs_out_on_shutdown() {
    let (port, stats) = acceptor().await;
    let hub = Hub::new(64);
    let (driver, handle) =
        SessionDriver::new(spec(port), Arc::new(TestVenue), hub.clone(), LocalCoordinator::new("solo"), opts())
            .unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(driver.run(stop_rx));
    wait_for("quotes", Duration::from_secs(5), || hub.published_total() >= 5).await;
    assert_eq!(handle.status.borrow().state, "ready");
    assert!(hub.latest(&key()).is_some());
    stop_tx.send(true).unwrap();
    task.await.unwrap();
    assert_eq!(stats.logouts.load(Ordering::SeqCst), 1, "graceful Logout on shutdown");

    let c = &handle.counters;
    assert_eq!(c.logons.load(Ordering::SeqCst), 1);
    assert_eq!(c.logon_rejects.load(Ordering::SeqCst), 0);
    let ended: Vec<_> = c.disconnects().filter(|(_, n)| *n > 0).collect();
    assert_eq!(ended, [("shutdown", 1)]);
    assert_eq!(hub.instrument_stats().iter().map(|i| i.quotes).sum::<u64>(), hub.published_total());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standby_takes_over_when_the_leader_dies() {
    let (port, stats) = acceptor().await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let timing = LeaseTiming {
        duration: Duration::from_millis(600),
        renew_every: Duration::from_millis(100),
        retry_every: Duration::from_millis(100),
    };
    let mut runs = Vec::new();
    for id in ["a", "b"] {
        let (d, h) =
            SessionDriver::new(spec(port), Arc::new(TestVenue), hub.clone(), cluster.member(id, None, timing), opts())
                .unwrap();
        let (_tx, rx) = watch::channel(false);
        runs.push((tokio::spawn(d.run(rx)), h, _tx));
    }
    wait_for("first leader ready", Duration::from_secs(5), || {
        runs.iter().any(|(_, h, _)| h.status.borrow().state == "ready")
    })
    .await;
    let leader = runs.iter().position(|(_, h, _)| h.status.borrow().state == "ready").unwrap();
    let standby = 1 - leader;
    assert_eq!(runs[standby].1.status.borrow().state, "standby");
    assert_eq!(stats.logons.load(Ordering::SeqCst), 1);

    // Crash the leader: no Logout, no lease release.
    runs[leader].0.abort();
    let before = hub.published_total();
    let took =
        wait_for("standby ready", Duration::from_secs(5), || runs[standby].1.status.borrow().state == "ready").await;
    wait_for("quotes resume", Duration::from_secs(5), || hub.published_total() >= before + 5).await;
    assert!(took < Duration::from_millis(1500), "failover took {took:?}");
    assert_eq!(stats.logons.load(Ordering::SeqCst), 2);
    assert_eq!(stats.refused.load(Ordering::SeqCst), 0, "never two logons at once");
}

/// A coordinator we can cut off, to model a leader partitioned from the API server.
struct Partitionable {
    inner: Arc<dyn Coordinator>,
    down: AtomicBool,
}

#[async_trait]
impl Coordinator for Partitionable {
    fn identity(&self) -> &str {
        self.inner.identity()
    }
    fn timing(&self) -> LeaseTiming {
        self.inner.timing()
    }
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(CoordError::Unavailable("partitioned".into()));
        }
        self.inner.try_acquire(lease).await
    }
    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(CoordError::Unavailable("partitioned".into()));
        }
        self.inner.renew(lease, state).await
    }
    async fn release(&self, lease: &str) -> Result<(), CoordError> {
        self.inner.release(lease).await
    }
    async fn leader(&self, lease: &str) -> Result<Option<LeaderInfo>, CoordError> {
        self.inner.leader(lease).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_leader_fences_itself_before_the_standby_logs_on() {
    let (port, stats) = acceptor().await;
    let hub = Hub::new(64);
    let cluster = MemoryCluster::new();
    let timing = LeaseTiming {
        duration: Duration::from_millis(800),
        renew_every: Duration::from_millis(100),
        retry_every: Duration::from_millis(100),
    };
    let a = Arc::new(Partitionable { inner: cluster.member("a", None, timing), down: AtomicBool::new(false) });
    let (da, ha) = SessionDriver::new(spec(port), Arc::new(TestVenue), hub.clone(), a.clone(), opts()).unwrap();
    let (_ta, ra) = watch::channel(false);
    tokio::spawn(da.run(ra));
    wait_for("a ready", Duration::from_secs(5), || ha.status.borrow().state == "ready").await;

    let (db, hb) =
        SessionDriver::new(spec(port), Arc::new(TestVenue), hub.clone(), cluster.member("b", None, timing), opts())
            .unwrap();
    let (_tb, rb) = watch::channel(false);
    tokio::spawn(db.run(rb));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(hb.status.borrow().state, "standby");

    a.down.store(true, Ordering::SeqCst); // a can no longer renew
    wait_for("b ready", Duration::from_secs(5), || hb.status.borrow().state == "ready").await;
    assert_eq!(stats.refused.load(Ordering::SeqCst), 0, "a logged out before b logged on");
    assert!(stats.logouts.load(Ordering::SeqCst) >= 1, "a said Logout when its lease ran out");
    assert_ne!(ha.status.borrow().state, "ready");
}

// ---------- a venue that keeps its numbers across connections ----------

/// Like [`TestVenue`], but sequence numbers survive a reconnect (no ResetSeqNumFlag).
struct KeepingVenue;

impl Venue for KeepingVenue {
    fn id(&self) -> &'static str {
        "test"
    }
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut parts = TestVenue.session(s)?;
        parts.config.reset_on_logon = false;
        Ok(parts)
    }
    fn market_data(&self, s: &SessionSettings) -> Result<Box<dyn MarketDataAdapter>, VenueError> {
        TestVenue.market_data(s)
    }
}

/// What the strict acceptor saw: the MsgSeqNum and time of every Logon it accepted or refused.
#[derive(Default)]
struct StrictStats {
    /// The next MsgSeqNum the acceptor expects from the client, kept across connections.
    expect_in: Mutex<u64>,
    logons: Mutex<Vec<(u64, Instant, bool)>>,
    quotes_sent: AtomicUsize,
}

/// An acceptor that, like most FIX venues, keeps sequence numbers across connections and
/// refuses a Logon below the number it expects with "MsgSeqNum too low, expecting N".
async fn strict_acceptor(expect_in: u64, venue_seq: u64) -> (u16, Arc<StrictStats>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let stats = Arc::new(StrictStats { expect_in: Mutex::new(expect_in), ..Default::default() });
    let st = stats.clone();
    let out_seq = Arc::new(AtomicUsize::new(venue_seq as usize));
    tokio::spawn(async move {
        loop {
            let (sock, _) = listener.accept().await.unwrap();
            tokio::spawn(strict_serve(sock, st.clone(), out_seq.clone()));
        }
    });
    (port, stats)
}

async fn strict_serve(sock: tokio::net::TcpStream, st: Arc<StrictStats>, out_seq: Arc<AtomicUsize>) {
    let (mut rd, wr) = sock.into_split();
    let wr = Arc::new(tokio::sync::Mutex::new(wr));
    let send = {
        let wr = wr.clone();
        move |m: OutMsg, seq: u64, poss_dup: bool| {
            let wr = wr.clone();
            async move {
                let mut header =
                    vec![(49, b"VENUE".to_vec()), (56, b"CLIENT".to_vec()), (34, seq.to_string().into_bytes())];
                if poss_dup {
                    header.push((43, b"Y".to_vec()));
                }
                header.push((52, tolmach_fix::format_utc_timestamp(Utc::now(), Default::default()).into_bytes()));
                let bytes = encode("FIX.4.4", &header, &m, &EncodeOptions::default());
                let _ = wr.lock().await.write_all(&bytes).await;
            }
        }
    };
    let next = {
        let out_seq = out_seq.clone();
        move || out_seq.fetch_add(1, Ordering::SeqCst) as u64
    };
    let mut dec = Decoder::new(DecodeOptions::default());
    let mut buf = vec![0u8; 4096];
    loop {
        let n = match rd.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => n,
        };
        dec.feed(&buf[..n]);
        while let Ok(Some(m)) = dec.next_message() {
            let seq = m.seq_num().unwrap();
            if m.msg_type() == "A" {
                let expected = *st.expect_in.lock().unwrap();
                let ok = seq >= expected;
                st.logons.lock().unwrap().push((seq, Instant::now(), ok));
                if !ok {
                    let text = format!("MsgSeqNum too low, expecting {expected} but received {seq}");
                    send(OutMsg::new("5").with(58, text), next(), false).await;
                    return;
                }
            }
            *st.expect_in.lock().unwrap() = seq + 1;
            match m.msg_type() {
                "A" => send(OutMsg::new("A").with(98, 0).with(108, 1), next(), false).await,
                "2" => {
                    // Gap-fill whatever the client asks for: market data is never replayed.
                    let begin = m.get_u64(7).unwrap();
                    let new_seq = out_seq.load(Ordering::SeqCst) as u64;
                    send(OutMsg::new("4").with(123, "Y").with(36, new_seq), begin, true).await;
                }
                "V" => {
                    let sym = m.get(55).unwrap().to_string();
                    for _ in 0..20 {
                        let quote = OutMsg::new("W")
                            .with(55, &sym)
                            .with(268, 2)
                            .with(269, 0)
                            .with(270, "1.06000")
                            .with(271, 1)
                            .with(269, 1)
                            .with(270, "1.06010")
                            .with(271, 1);
                        send(quote, next(), false).await;
                        st.quotes_sent.fetch_add(1, Ordering::SeqCst);
                    }
                }
                "1" => send(OutMsg::new("0").with(112, m.get(112).unwrap_or("")), next(), false).await,
                "5" => send(OutMsg::new("5"), next(), false).await,
                _ => {}
            }
        }
    }
}

/// Records every lease write with its time.
struct Recording {
    inner: Arc<dyn Coordinator>,
    writes: Mutex<Vec<(LeaseState, Instant)>>,
}

#[async_trait]
impl Coordinator for Recording {
    fn identity(&self) -> &str {
        self.inner.identity()
    }
    fn timing(&self) -> LeaseTiming {
        self.inner.timing()
    }
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        self.inner.try_acquire(lease).await
    }
    async fn renew(&self, lease: &str, state: &LeaseState) -> Result<(), CoordError> {
        self.inner.renew(lease, state).await?;
        self.writes.lock().unwrap().push((state.clone(), Instant::now()));
        Ok(())
    }
    async fn release(&self, lease: &str) -> Result<(), CoordError> {
        self.inner.release(lease).await
    }
    async fn leader(&self, lease: &str) -> Result<Option<LeaderInfo>, CoordError> {
        self.inner.leader(lease).await
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_start_takes_the_number_the_venue_expects_after_raising_the_ceiling() {
    // The venue last saw 6999 from this CompID (another client, or numbers lost with the
    // lease); we start cold at 1.
    let (port, stats) = strict_acceptor(7000, 50_000).await;
    let hub = Hub::new(64);
    let coord = Arc::new(Recording { inner: LocalCoordinator::new("solo"), writes: Mutex::new(Vec::new()) });
    let (driver, handle) =
        SessionDriver::new(spec(port), Arc::new(KeepingVenue), hub.clone(), coord.clone(), opts()).unwrap();
    let (stop_tx, stop_rx) = watch::channel(false);
    let task = tokio::spawn(driver.run(stop_rx));
    wait_for("quotes", Duration::from_secs(5), || hub.published_total() >= 5).await;
    assert_eq!(handle.status.borrow().state, "ready");

    let logons = stats.logons.lock().unwrap().clone();
    assert_eq!(logons.len(), 2, "one refusal, then one Logon at the expected number: {logons:?}");
    assert_eq!((logons[0].0, logons[0].2), (1, false));
    assert_eq!((logons[1].0, logons[1].2), (7000, true));
    let second_logon_at = logons[1].1;
    let covered =
        coord.writes.lock().unwrap().iter().any(|(s, at)| s.next_out_ceiling > 7000 && *at <= second_logon_at);
    assert!(covered, "the out-ceiling above 7000 is persisted before the Logon at 7000 goes out");
    assert!(handle.status.borrow().next_out > 7000);

    let c = &handle.counters;
    assert_eq!(c.logon_rejects.load(Ordering::SeqCst), 1, "the refused Logon is counted");
    assert_eq!(c.logons.load(Ordering::SeqCst), 1);
    let ended: Vec<_> = c.disconnects().filter(|(_, n)| *n > 0).collect();
    assert_eq!(ended, [("logon_rejected", 1)], "the refusal ended the first connection");

    stop_tx.send(true).unwrap();
    task.await.unwrap();
}
