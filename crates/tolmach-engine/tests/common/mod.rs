//! Shared by the driver and router tests that run against a scripted FIX acceptor: a venue
//! plugin for an order session on a venue that keeps sequence numbers across connections, the
//! acceptor itself, and coordinators with faults.

#![allow(dead_code)] // each test file uses part of it

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, mpsc};
use tolmach_engine::coord::{CoordError, LeaderInfo, LeaseTiming};
use tolmach_engine::driver::DriverOptions;
use tolmach_engine::{Coordinator, Endpoint, LeaseState, OrderUpdate, SessionSpec};
use tolmach_fix::{DecodeOptions, Decoder, EncodeOptions, Message, OutMsg, encode};
use tolmach_model::order::{CancelOrder, NewOrder, OrdType, OrderEvent, Side, TimeInForce};
use tolmach_model::{Symbol, VenueId};
use tolmach_session::{NoHooks, Schedule, SessionConfig};
use tolmach_venue::util;
use tolmach_venue::{Capabilities, OrderAdapter, Role, SessionParts, SessionSettings, Venue, VenueError};

// ---------- an order venue plugin; sequence numbers are kept across connections ----------

pub struct KeepVenue;

impl Venue for KeepVenue {
    fn id(&self) -> &'static str {
        "test"
    }
    fn session(&self, s: &SessionSettings) -> Result<SessionParts, VenueError> {
        let mut config = SessionConfig::new("FIX.4.4", &s.sender_comp_id, &s.target_comp_id);
        config.reset_on_logon = false;
        config.heartbeat = Duration::from_secs(1);
        Ok(SessionParts {
            config,
            hooks: Arc::new(NoHooks),
            schedule: Schedule::always(),
            capabilities: Capabilities { concurrent_sessions: false, resend: true },
        })
    }
    fn orders(&self, s: &SessionSettings) -> Result<Box<dyn OrderAdapter>, VenueError> {
        Ok(Box::new(TestOrders { venue: s.venue.clone() }))
    }
}

pub struct TestOrders {
    venue: VenueId,
}

impl OrderAdapter for TestOrders {
    fn new_order(&mut self, o: &NewOrder, _: chrono::DateTime<Utc>) -> Result<OutMsg, VenueError> {
        Ok(OutMsg::new("D")
            .with(11, &o.cl_ord_id)
            .with(55, &o.symbol)
            .with(54, util::fix_side(o.side))
            .with(38, o.qty)
            .with(40, 1))
    }
    fn cancel(&mut self, c: &CancelOrder, _: chrono::DateTime<Utc>) -> Result<OutMsg, VenueError> {
        Ok(OutMsg::new("F").with(11, &c.cl_ord_id).with(41, &c.orig_cl_ord_id))
    }
    fn status_request(&mut self, o: &NewOrder, _: Option<&str>) -> Result<OutMsg, VenueError> {
        Ok(OutMsg::new("H").with(11, &o.cl_ord_id).with(55, &o.symbol))
    }
    fn on_message(&mut self, msg: &Message) -> Option<OrderEvent> {
        match msg.msg_type() {
            "8" => util::execution(&self.venue, msg, Some(Symbol::new("EUR/USD"))).map(OrderEvent::Execution),
            _ => None,
        }
    }
}

pub fn spec(port: u16) -> SessionSpec {
    SessionSpec {
        name: "test-oe".into(),
        endpoint: Endpoint { host: "127.0.0.1".into(), port, tls: false, sni: None },
        settings: SessionSettings {
            venue: VenueId::new("test"),
            role: Role::Orders,
            sender_comp_id: "CLIENT".into(),
            target_comp_id: "VENUE".into(),
            heartbeat: None,
            credentials: BTreeMap::new(),
            options: BTreeMap::new(),
            instruments: vec![],
        },
        symbols: vec![],
    }
}

pub fn opts() -> DriverOptions {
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

pub fn order() -> NewOrder {
    NewOrder {
        venue: VenueId::new("test"),
        cl_ord_id: String::new(),
        symbol: Symbol::new("EUR/USD"),
        side: Side::Buy,
        qty: Decimal::new(1000, 0),
        ord_type: OrdType::Market,
        price: None,
        tif: TimeInForce::Ioc,
        account: None,
    }
}

pub async fn wait_for(what: &str, timeout: Duration, mut f: impl FnMut() -> bool) {
    let t0 = Instant::now();
    while !f() {
        assert!(t0.elapsed() < timeout, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The order updates waiting in a router's channel, as JSON.
pub fn updates(rx: &mut broadcast::Receiver<Arc<OrderUpdate>>) -> Vec<serde_json::Value> {
    let mut v = Vec::new();
    while let Ok(u) = rx.try_recv() {
        v.push(serde_json::from_slice(&u.json).unwrap());
    }
    v
}

// ---------- the scripted acceptor ----------

#[derive(Clone, Copy)]
pub struct AcceptorOpts {
    /// Answer a ResendRequest by replaying application messages (PossDup=Y), as venues do
    /// for execution reports; otherwise gap-fill them.
    pub replay_app: bool,
    /// How long after its Logon the ResendRequest goes out, when our Logon was above the
    /// number the acceptor expects. Zero: in the same write as the Logon.
    pub resend_delay: Duration,
}

#[derive(Default)]
pub struct AcceptorState {
    pub expect_in: u64,
    pub out_seq: u64,
    /// Every message sent, by MsgSeqNum: Some for application messages (kept for a replay),
    /// None for session messages.
    log: BTreeMap<u64, Option<OutMsg>>,
    /// Waiting for the client's GapFill; what arrives meanwhile is held.
    gap: bool,
    held: Vec<Message>,
    /// ClOrdIDs of orders that arrived and were skipped under the client's GapFill.
    pub skipped: Vec<String>,
    /// ClOrdIDs of orders processed.
    pub orders: Vec<String>,
    active: Option<u64>,
    writers: HashMap<u64, mpsc::UnboundedSender<Vec<u8>>>,
    exec_n: u64,
    /// Application messages replayed with PossDup=Y.
    pub replayed: u64,
    /// Logouts received from a logged-on client.
    pub logouts: u64,
    /// Logons refused because their MsgSeqNum was below the number expected.
    pub refused_low: u64,
    /// Every Logon accepted: its MsgSeqNum and the number of daily resets before it.
    pub accepted: Vec<(u64, u64)>,
    pub resets: u64,
}

/// A FIX acceptor over TCP that, like most venues, keeps sequence numbers across
/// connections; refuses a Logon below the number it expects ("MsgSeqNum too low, expecting
/// N"); allows one session; asks for a resend when a Logon is above that number and holds what
/// arrives until the client's GapFill, skipping what the GapFill covers; acks and fills every
/// order at once.
pub struct Acceptor {
    pub st: Mutex<AcceptorState>,
    opts: AcceptorOpts,
}

fn frame(m: &OutMsg, seq: u64, poss_dup: bool) -> Vec<u8> {
    let now = tolmach_fix::format_utc_timestamp(Utc::now(), Default::default());
    let mut header = vec![(49, b"VENUE".to_vec()), (56, b"CLIENT".to_vec()), (34, seq.to_string().into_bytes())];
    if poss_dup {
        header.push((43, b"Y".to_vec()));
    }
    header.push((52, now.clone().into_bytes()));
    if poss_dup {
        header.push((122, now.into_bytes()));
    }
    encode("FIX.4.4", &header, m, &EncodeOptions::default()).to_vec()
}

impl Acceptor {
    /// Listens on a free port; `expect_in` is the first MsgSeqNum it expects from the client.
    pub async fn start(opts: AcceptorOpts, expect_in: u64) -> (u16, Arc<Acceptor>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor =
            Arc::new(Acceptor { st: Mutex::new(AcceptorState { expect_in, out_seq: 1, ..Default::default() }), opts });
        let a = acceptor.clone();
        tokio::spawn(async move {
            let mut id = 0u64;
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                id += 1;
                tokio::spawn(a.clone().serve(sock, id));
            }
        });
        (port, acceptor)
    }

    async fn serve(self: Arc<Self>, sock: tokio::net::TcpStream, id: u64) {
        let (mut rd, mut wr) = sock.into_split();
        let (tx, mut rx) = mpsc::unbounded_channel::<Vec<u8>>();
        self.st.lock().unwrap().writers.insert(id, tx);
        tokio::spawn(async move {
            while let Some(b) = rx.recv().await {
                if wr.write_all(&b).await.is_err() {
                    break;
                }
            }
            let _ = wr.shutdown().await;
        });
        let mut dec = Decoder::new(DecodeOptions::default());
        let mut buf = vec![0u8; 8192];
        loop {
            let n = match rd.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            dec.feed(&buf[..n]);
            while let Ok(Some(m)) = dec.next_message() {
                self.clone().on_msg(id, m);
            }
        }
        let mut st = self.st.lock().unwrap();
        Self::close(&mut st, id);
    }

    /// The daily break: every connection closed, sequence numbers restart at 1.
    pub fn reset(&self) {
        let mut st = self.st.lock().unwrap();
        st.writers.clear();
        st.active = None;
        st.gap = false;
        st.held.clear();
        st.expect_in = 1;
        st.out_seq = 1;
        st.log.clear();
        st.resets += 1;
    }

    fn emit(st: &mut AcceptorState, id: u64, m: OutMsg, app: bool) {
        let seq = st.out_seq;
        st.out_seq += 1;
        let bytes = frame(&m, seq, false);
        st.log.insert(seq, app.then_some(m));
        if let Some(w) = st.writers.get(&id) {
            let _ = w.send(bytes);
        }
    }

    fn close(st: &mut AcceptorState, id: u64) {
        st.writers.remove(&id);
        if st.active == Some(id) {
            st.active = None;
            st.gap = false;
            st.held.clear();
        }
    }

    fn on_msg(self: Arc<Self>, id: u64, m: Message) {
        let mut st = self.st.lock().unwrap();
        let seq = m.seq_num().unwrap();
        if m.msg_type() == "A" {
            self.on_logon(&mut st, id, seq);
            return;
        }
        if st.active != Some(id) {
            return;
        }
        if st.gap {
            if m.msg_type() == "4" && m.get_flag(123) {
                // The client's GapFill: what was held below NewSeqNo is skipped.
                let new = m.get_u64(36).unwrap();
                let held = std::mem::take(&mut st.held);
                st.expect_in = st.expect_in.max(new);
                st.gap = false;
                let mut later = Vec::new();
                for h in held {
                    if h.seq_num().unwrap() < new {
                        if h.msg_type() == "D" {
                            st.skipped.push(h.get(11).unwrap().to_string());
                        }
                    } else {
                        later.push(h);
                    }
                }
                later.sort_by_key(|h| h.seq_num());
                for h in later {
                    if h.seq_num() == Some(st.expect_in) {
                        st.expect_in += 1;
                        self.process(&mut st, id, &h);
                    }
                }
            } else if m.msg_type() == "2" {
                self.process(&mut st, id, &m);
            } else if seq >= st.expect_in {
                st.held.push(m);
            }
            return;
        }
        if seq < st.expect_in {
            if !m.get_flag(43) {
                Self::emit(&mut st, id, OutMsg::new("5").with(58, "MsgSeqNum too low"), false);
                Self::close(&mut st, id);
            }
            return;
        }
        if seq > st.expect_in {
            st.gap = true;
            st.held.push(m);
            let begin = st.expect_in;
            Self::emit(&mut st, id, OutMsg::new("2").with(7, begin).with(16, 0), false);
            return;
        }
        st.expect_in += 1;
        self.process(&mut st, id, &m);
    }

    fn on_logon(self: &Arc<Self>, st: &mut AcceptorState, id: u64, seq: u64) {
        if st.active.is_some_and(|a| a != id) {
            if let Some(w) = st.writers.get(&id) {
                let _ = w.send(frame(&OutMsg::new("5").with(58, "already logged on"), 0, false));
            }
            Self::close(st, id);
            return;
        }
        if seq < st.expect_in {
            st.refused_low += 1;
            let text = format!("MsgSeqNum too low, expecting {} but received {seq}", st.expect_in);
            Self::emit(st, id, OutMsg::new("5").with(58, text), false);
            Self::close(st, id);
            return;
        }
        st.active = Some(id);
        let resets = st.resets;
        st.accepted.push((seq, resets));
        Self::emit(st, id, OutMsg::new("A").with(98, 0).with(108, 1), false);
        if seq == st.expect_in {
            st.expect_in = seq + 1;
            return;
        }
        // Above what we expect: ask for the rest, hold everything until the GapFill.
        st.gap = true;
        let begin = st.expect_in;
        if self.opts.resend_delay.is_zero() {
            Self::emit(st, id, OutMsg::new("2").with(7, begin).with(16, 0), false);
        } else {
            let acceptor = self.clone();
            let delay = self.opts.resend_delay;
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let mut st = acceptor.st.lock().unwrap();
                if st.active == Some(id) {
                    Self::emit(&mut st, id, OutMsg::new("2").with(7, begin).with(16, 0), false);
                }
            });
        }
    }

    fn process(&self, st: &mut AcceptorState, id: u64, m: &Message) {
        match m.msg_type() {
            "D" => {
                let cl = m.get(11).unwrap().to_string();
                st.orders.push(cl.clone());
                st.exec_n += 1;
                let n = st.exec_n;
                let exec = |exec_id: String, exec_type: &str, ord_status: &str, last: i64, cum: i64| {
                    OutMsg::new("8")
                        .with(37, format!("OID-{n}"))
                        .with(11, &cl)
                        .with(17, exec_id)
                        .with(150, exec_type)
                        .with(39, ord_status)
                        .with(55, "EUR/USD")
                        .with(54, 1)
                        .with(38, 1000)
                        .with(32, last)
                        .with(31, if last > 0 { "1.1" } else { "0" })
                        .with(14, cum)
                        .with(151, 1000 - cum)
                        .with(6, if cum > 0 { "1.1" } else { "0" })
                };
                Self::emit(st, id, exec(format!("E{n}-ack"), "0", "0", 0, 0), true);
                Self::emit(st, id, exec(format!("E{n}-fill"), "F", "2", 1000, 1000), true);
            }
            "2" => {
                let begin = m.get_u64(7).unwrap();
                let end = match m.get_u64(16) {
                    Some(0) | None => st.out_seq - 1,
                    Some(e) => e,
                };
                let mut out = Vec::new();
                for s in begin..=end {
                    match st.log.get(&s) {
                        Some(Some(app)) if self.opts.replay_app => {
                            out.push(frame(app, s, true));
                            st.replayed += 1;
                        }
                        _ => out.push(frame(&OutMsg::new("4").with(123, "Y").with(36, s + 1), s, true)),
                    }
                }
                if let Some(w) = st.writers.get(&id) {
                    for b in out {
                        let _ = w.send(b);
                    }
                }
            }
            "1" => Self::emit(st, id, OutMsg::new("0").with(112, m.get(112).unwrap_or("")), false),
            "5" => {
                st.logouts += 1;
                Self::emit(st, id, OutMsg::new("5"), false);
                Self::close(st, id);
            }
            _ => {}
        }
    }
}

// ---------- a coordinator with faults ----------

/// A replica cut off from the API server once `down` is set: renewals fail at once, and an
/// acquire waits `hang` (a client's timeout against an unreachable server) before it fails.
pub struct CutOff {
    pub inner: Arc<dyn Coordinator>,
    pub down: AtomicBool,
    pub hang: Duration,
}

impl CutOff {
    pub fn new(inner: Arc<dyn Coordinator>, hang: Duration) -> Arc<Self> {
        Arc::new(Self { inner, down: AtomicBool::new(false), hang })
    }
    pub fn cut(&self) {
        self.down.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl Coordinator for CutOff {
    fn identity(&self) -> &str {
        self.inner.identity()
    }
    fn timing(&self) -> LeaseTiming {
        self.inner.timing()
    }
    async fn try_acquire(&self, lease: &str) -> Result<Option<Option<LeaseState>>, CoordError> {
        if self.down.load(Ordering::SeqCst) {
            tokio::time::sleep(self.hang).await;
            return Err(CoordError::Unavailable("timed out".into()));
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
        if self.down.load(Ordering::SeqCst) {
            return Err(CoordError::Unavailable("partitioned".into()));
        }
        self.inner.leader(lease).await
    }
}
