//! Runs one venue session for as long as the process lives.
//!
//! ```text
//!   standby ──acquire lease──▶ leader term ─┬─ schedule closed: wait
//!      ▲                                    ├─ connect ─ logon ─ ready ─ quotes ──▶ hub
//!      │                                    ├─ disconnect: backoff, reconnect
//!      └────── lease lost / hung / handover ┘
//! ```
//!
//! The FIX session itself is the sans-IO [`Session`]; this module only moves bytes, keeps
//! time, renews the lease, and translates venue messages through the venue's adapters.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, broadcast, mpsc, watch};
use tolmach_fix::{DecodeOptions, Decoder, OutMsg};
use tolmach_model::InstrumentKey;
use tolmach_model::Symbol;
use tolmach_model::md::MdEvent;
use tolmach_model::order::{CancelOrder, NewOrder, OrderEvent};
use tolmach_session::{Now, Output, Schedule, SeqNums, Session, SessionEvent, State, expected_seq_num};
use tolmach_venue::{
    MarketDataAdapter, OrderAdapter, Role as SessionRole, SessionParts, SessionSettings, Venue, VenueError,
};
use tracing::{debug, info, warn};

use crate::coord::{CoordError, Coordinator, LeaseState};
use crate::hub::{FeedStatus, Hub};
use crate::metrics::SessionCounters;
use crate::transport::{self, Endpoint};

/// One configured session.
#[derive(Clone, Debug)]
pub struct SessionSpec {
    /// Unique name; also the lease name.
    pub name: String,
    pub endpoint: Endpoint,
    pub settings: SessionSettings,
    /// Market data to subscribe to (market-data role).
    pub symbols: Vec<Symbol>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    Leader,
    Follower,
}

#[derive(Clone, Debug, Serialize)]
pub struct SessionStatus {
    pub session: String,
    pub venue: String,
    pub role: Role,
    /// standby, closed, connecting, logon, ready, backoff, stopped
    pub state: String,
    pub leader: Option<String>,
    pub leader_address: Option<String>,
    pub last_error: Option<String>,
    pub next_in: u64,
    pub next_out: u64,
    pub ready_since: Option<DateTime<Utc>>,
    pub quotes: u64,
}

pub enum OrderCommand {
    New(NewOrder),
    Cancel(CancelOrder),
    /// Ask the venue for an order's current state (reconciliation after a failover).
    Status {
        order: NewOrder,
        order_id: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub struct DriverOptions {
    /// How far ahead of the last sent MsgSeqNum the persisted ceiling runs.
    pub ceiling_block: u64,
    pub tick: Duration,
    pub connect_timeout: Duration,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// The session loop not making progress for this long counts as hung: stop renewing.
    pub hang_after: Duration,
    /// Not ready for this long while the venue is open: hand the lease to a standby,
    /// which may have the working network path.
    pub handover_after: Duration,
}

impl Default for DriverOptions {
    fn default() -> Self {
        Self {
            ceiling_block: 1000,
            tick: Duration::from_millis(100),
            connect_timeout: Duration::from_secs(10),
            backoff_min: Duration::from_secs(1),
            backoff_max: Duration::from_secs(30),
            hang_after: Duration::from_secs(5),
            handover_after: Duration::from_secs(90),
        }
    }
}

pub struct DriverHandle {
    pub status: watch::Receiver<SessionStatus>,
    pub orders: Option<mpsc::Sender<OrderCommand>>,
    pub order_events: broadcast::Sender<OrderEvent>,
    /// Venue time to decode time of quotes, in seconds (wire plus the venue's own delay).
    pub wire_latency: Arc<crate::metrics::Histogram>,
    /// Logons, disconnects, rejects and resets of this session on this replica.
    pub counters: Arc<SessionCounters>,
    /// When the venue holds this session open.
    pub schedule: Schedule,
}

pub struct SessionDriver {
    spec: SessionSpec,
    venue: Arc<dyn Venue>,
    parts: SessionParts,
    hub: Arc<Hub>,
    coord: Arc<dyn Coordinator>,
    status: watch::Sender<SessionStatus>,
    orders_rx: Option<mpsc::Receiver<OrderCommand>>,
    order_events: broadcast::Sender<OrderEvent>,
    opts: DriverOptions,
    base: Instant,
    wire_latency: Arc<crate::metrics::Histogram>,
    counters: Arc<SessionCounters>,
}

/// Lease deadline as milliseconds since `base`; writes to the venue stop after it.
struct Fence {
    deadline_ms: AtomicU64,
}

impl Fence {
    fn valid(&self, base: Instant) -> bool {
        (base.elapsed().as_millis() as u64) < self.deadline_ms.load(Ordering::Acquire)
    }
    fn remaining(&self, base: Instant) -> Duration {
        Duration::from_millis(
            self.deadline_ms.load(Ordering::Acquire).saturating_sub(base.elapsed().as_millis() as u64),
        )
    }
    fn extend(&self, base: Instant, until: Instant) {
        self.deadline_ms.store(until.duration_since(base).as_millis() as u64, Ordering::Release);
    }
}

struct Shared {
    seq: SeqNums,
    epoch: Option<DateTime<Utc>>,
    /// The epoch the lease carries (the last successful write).
    persisted_epoch: Option<DateTime<Utc>>,
    persisted_ceiling: u64,
    wanted_ceiling: u64,
    last_progress: Instant,
    handover: bool,
}

enum ConnEnd {
    /// The reason label (one of [`crate::metrics::DISCONNECT_REASONS`]) and the detail.
    Disconnected(&'static str, String),
    LeaseLost,
    Shutdown,
}

/// Sorts the reason a [`Session`] gives for breaking off into a reason label. The texts are
/// the session's own (`Session::disconnect`); an unknown one counts as a protocol error.
fn session_disconnect_reason(text: &str) -> &'static str {
    if text.starts_with("logout:") {
        "logout"
    } else if text.starts_with("logon rejected") {
        "logon_rejected"
    } else if text.ends_with("timeout") || text.contains("did not answer") || text.contains("not answered") {
        "timeout"
    } else {
        "protocol"
    }
}

impl SessionDriver {
    pub fn new(
        spec: SessionSpec,
        venue: Arc<dyn Venue>,
        hub: Arc<Hub>,
        coord: Arc<dyn Coordinator>,
        opts: DriverOptions,
    ) -> Result<(Self, DriverHandle), VenueError> {
        let parts = venue.session(&spec.settings)?;
        // Build adapters once up front so configuration errors surface at start-up.
        match spec.settings.role {
            SessionRole::MarketData => {
                let mut md = venue.market_data(&spec.settings)?;
                md.subscribe(&spec.symbols)?;
                for s in &spec.symbols {
                    hub.declare(InstrumentKey { venue: spec.settings.venue.clone(), symbol: s.clone() });
                }
            }
            SessionRole::Orders => {
                venue.orders(&spec.settings)?;
            }
        }
        let status = SessionStatus {
            session: spec.name.clone(),
            venue: spec.settings.venue.to_string(),
            role: Role::Follower,
            state: "standby".into(),
            leader: None,
            leader_address: None,
            last_error: None,
            next_in: 0,
            next_out: 0,
            ready_since: None,
            quotes: 0,
        };
        let (status_tx, status_rx) = watch::channel(status);
        let (orders_tx, orders_rx) = match spec.settings.role {
            SessionRole::Orders => {
                let (tx, rx) = mpsc::channel(1024);
                (Some(tx), Some(rx))
            }
            SessionRole::MarketData => (None, None),
        };
        let order_events = broadcast::channel(4096).0;
        let wire_latency = Arc::new(crate::metrics::Histogram::default());
        let counters = Arc::new(SessionCounters::default());
        let handle = DriverHandle {
            status: status_rx,
            orders: orders_tx,
            order_events: order_events.clone(),
            wire_latency: wire_latency.clone(),
            counters: counters.clone(),
            schedule: parts.schedule.clone(),
        };
        Ok((
            Self {
                spec,
                venue,
                parts,
                hub,
                coord,
                status: status_tx,
                orders_rx,
                order_events,
                opts,
                base: Instant::now(),
                wire_latency,
                counters,
            },
            handle,
        ))
    }

    fn feed_status(&self, live: bool, role: &str) {
        self.hub.set_status(FeedStatus {
            session: self.spec.name.clone(),
            venue: self.spec.settings.venue.to_string(),
            state: if live { "live" } else { "down" }.into(),
            role: role.into(),
        });
    }

    fn set_state(&self, state: &str, err: Option<String>) {
        self.status.send_modify(|s| {
            s.state = state.into();
            if err.is_some() {
                s.last_error = err;
            }
            if state != "ready" {
                s.ready_since = None;
            }
        });
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let lease = self.spec.name.clone();
        let timing = self.coord.timing();
        loop {
            if *shutdown.borrow() {
                break;
            }
            // Standby until we hold the lease.
            // Nothing may wait in the order channel while this replica has no session.
            self.refuse_queued();
            let acquired = match self.coord.try_acquire(&lease).await {
                Ok(Some(state)) => state,
                Ok(None) => {
                    let leader = self.coord.leader(&lease).await.ok().flatten();
                    self.status.send_modify(|s| {
                        s.role = Role::Follower;
                        s.state = "standby".into();
                        s.leader = leader.as_ref().map(|l| l.holder.clone());
                        s.leader_address = leader.as_ref().and_then(|l| l.address.clone());
                    });
                    if tokio::time::timeout(timing.retry_every, shutdown.changed()).await.is_ok() {
                        break;
                    }
                    continue;
                }
                Err(e) => {
                    self.set_state("standby", Some(e.to_string()));
                    if tokio::time::timeout(timing.retry_every, shutdown.changed()).await.is_ok() {
                        break;
                    }
                    continue;
                }
            };
            info!(session = %lease, identity = self.coord.identity(), "acquired leadership");
            self.status.send_modify(|s| {
                s.role = Role::Leader;
                s.leader = Some(self.coord.identity().to_string());
                s.leader_address = None;
            });
            let handover = self.leader_term(acquired, &mut shutdown).await;
            // The term is over: say so now. The next try_acquire may take as long as the
            // coordinator's client timeout, and until it returns the router would take this
            // replica for the ready leader and queue orders nobody sends.
            self.status.send_modify(|s| {
                s.role = Role::Follower;
                s.state = "standby".into();
                s.ready_since = None;
                s.leader = None;
                s.leader_address = None;
            });
            self.refuse_queued();
            self.feed_status(false, "leader");
            if handover {
                warn!(session = %lease, "handing leadership over");
                let _ = self.coord.release(&lease).await;
                // Give a standby the chance to take it before we compete again.
                let _ = tokio::time::timeout(timing.duration, shutdown.changed()).await;
            }
        }
        self.set_state("stopped", None);
        self.feed_status(false, "leader");
        let _ = self.coord.release(&lease).await;
    }

    /// Returns true when leadership should be handed over.
    async fn leader_term(&mut self, acquired: Option<LeaseState>, shutdown: &mut watch::Receiver<bool>) -> bool {
        let lease = self.spec.name.clone();
        let timing = self.coord.timing();
        let schedule = self.parts.schedule.clone();
        let epoch = schedule.epoch(Utc::now());
        let seq = match &acquired {
            Some(st) if st.epoch == epoch && st.next_out_ceiling > 0 => {
                SeqNums { next_in: st.next_in_floor.max(1), next_out: st.next_out_ceiling.max(1) }
            }
            _ => SeqNums::default(),
        };
        let first_ceiling = seq.next_out + self.opts.ceiling_block;
        let fence = Arc::new(Fence { deadline_ms: AtomicU64::new(0) });
        let started = Instant::now();
        let initial = LeaseState { epoch, next_in_floor: seq.next_in, next_out_ceiling: first_ceiling };
        if let Err(e) = self.coord.renew(&lease, &initial).await {
            self.set_state("standby", Some(e.to_string()));
            return false;
        }
        let margin = (timing.duration / 5).max(Duration::from_millis(500));
        fence.extend(self.base, started + timing.duration - margin);
        let shared = Arc::new(Mutex::new(Shared {
            seq,
            epoch,
            persisted_epoch: epoch,
            persisted_ceiling: first_ceiling,
            wanted_ceiling: first_ceiling,
            last_progress: Instant::now(),
            handover: false,
        }));
        let lost = Arc::new(AtomicBool::new(false));
        let lost_notify = Arc::new(Notify::new());
        let early = Arc::new(Notify::new());
        let (ceiling_tx, mut ceiling_rx) = watch::channel(first_ceiling);
        let (stop_tx, stop_rx) = watch::channel(false);
        let renew = tokio::spawn(renew_loop(RenewCtx {
            coord: self.coord.clone(),
            lease: lease.clone(),
            shared: shared.clone(),
            fence: fence.clone(),
            base: self.base,
            lost: lost.clone(),
            lost_notify: lost_notify.clone(),
            early: early.clone(),
            ceiling_tx,
            hang_after: self.opts.hang_after,
            margin,
            stop: stop_rx,
        }));

        let mut backoff = self.opts.backoff_min;
        let mut not_ready_since = Instant::now();
        let mut handover = false;
        loop {
            if lost.load(Ordering::Acquire) || *shutdown.borrow() {
                break;
            }
            let now = Utc::now();
            if !schedule.is_open(now) {
                self.set_state("closed", None);
                let wait = (schedule.next_open(now) - now)
                    .to_std()
                    .unwrap_or(Duration::from_secs(1))
                    .max(Duration::from_millis(50));
                shared.lock().unwrap().last_progress = Instant::now();
                tokio::select! {
                    _ = sleep_with_progress(wait, &shared) => {}
                    _ = lost_notify.notified() => break,
                    _ = shutdown.changed() => break,
                }
                not_ready_since = Instant::now();
                continue;
            }
            // A new schedule epoch is a new FIX session: numbers restart at 1.
            let epoch_now = schedule.epoch(now);
            {
                let mut s = shared.lock().unwrap();
                if s.epoch != epoch_now {
                    info!(session = %lease, "schedule epoch changed: sequence numbers restart at 1");
                    self.counters.seq_resets.fetch_add(1, Ordering::Relaxed);
                    s.epoch = epoch_now;
                    s.seq = SeqNums::default();
                    early.notify_one();
                }
            }
            // The Logon is not held by the out-ceiling, and a refused Logon may have moved
            // next_out past it (the venue named the number it expects). Persist a ceiling above
            // next_out first, so a successor can never reuse a number we send.
            if !self.ceiling_above_next_out(&shared, &early, &mut ceiling_rx, &lost, &lost_notify, shutdown).await {
                break;
            }
            self.set_state("connecting", None);
            let res = transport::connect(&self.spec.endpoint, self.opts.connect_timeout).await;
            let end = match res {
                Err(e) => ConnEnd::Disconnected(
                    "connect",
                    format!("connect {}:{}: {e}", self.spec.endpoint.host, self.spec.endpoint.port),
                ),
                Ok(stream) => {
                    self.run_connection(stream, &shared, &fence, &lost_notify, &lost, &early, &mut ceiling_rx, shutdown)
                        .await
                }
            };
            match end {
                ConnEnd::Shutdown => {
                    self.counters.disconnected("shutdown");
                    break;
                }
                ConnEnd::LeaseLost => {
                    self.counters.disconnected("lease");
                    break;
                }
                ConnEnd::Disconnected(kind, reason) => {
                    self.counters.disconnected(kind);
                    warn!(session = %lease, %reason, kind, "session ended");
                    self.feed_status(false, "leader");
                    let was_ready = self.status.borrow().ready_since.is_some();
                    self.set_state("backoff", Some(reason));
                    if was_ready {
                        backoff = self.opts.backoff_min;
                        not_ready_since = Instant::now();
                    }
                    if not_ready_since.elapsed() >= self.opts.handover_after {
                        handover = true;
                        shared.lock().unwrap().handover = true;
                        break;
                    }
                    tokio::select! {
                        _ = sleep_with_progress(backoff, &shared) => {}
                        _ = lost_notify.notified() => break,
                        _ = shutdown.changed() => break,
                    }
                    self.refuse_queued();
                    backoff = (backoff * 2).min(self.opts.backoff_max);
                }
            }
        }
        let _ = stop_tx.send(true);
        let _ = renew.await;
        handover
    }

    /// Waits until the persisted out-ceiling is above `next_out`, asking the renew loop for a
    /// higher one when it is not. Returns false when the lease is lost or we shut down first.
    async fn ceiling_above_next_out(
        &self,
        shared: &Arc<Mutex<Shared>>,
        early: &Arc<Notify>,
        ceiling_rx: &mut watch::Receiver<u64>,
        lost: &Arc<AtomicBool>,
        lost_notify: &Arc<Notify>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        loop {
            if lost.load(Ordering::Acquire) || *shutdown.borrow() {
                return false;
            }
            let (next_out, wait) = {
                let mut s = shared.lock().unwrap();
                let next_out = s.seq.next_out;
                if next_out + self.opts.ceiling_block / 2 > s.persisted_ceiling {
                    s.wanted_ceiling = s.wanted_ceiling.max(next_out + self.opts.ceiling_block);
                    early.notify_one();
                }
                // A new FIX session: the lease must say so before its first Logon, or a
                // successor would take the numbers we are about to use for the old session's
                // and start at 1 behind us.
                let epoch_unsaved = s.persisted_epoch != s.epoch;
                if epoch_unsaved {
                    early.notify_one();
                }
                (next_out, next_out >= s.persisted_ceiling || epoch_unsaved)
            };
            if !wait {
                return true;
            }
            debug!(session = %self.spec.name, next_out, "waiting for an out-ceiling above next_out before the Logon");
            tokio::select! {
                _ = ceiling_rx.changed() => {}
                _ = sleep_with_progress(Duration::from_millis(250), shared) => {}
                _ = lost_notify.notified() => return false,
                _ = shutdown.changed() => return false,
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_connection(
        &mut self,
        stream: Box<dyn transport::Stream>,
        shared: &Arc<Mutex<Shared>>,
        fence: &Arc<Fence>,
        lost_notify: &Arc<Notify>,
        lost: &Arc<AtomicBool>,
        early: &Arc<Notify>,
        ceiling_rx: &mut watch::Receiver<u64>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> ConnEnd {
        let (mut rd, mut wr) = tokio::io::split(stream);
        let (seq, ceiling) = {
            let s = shared.lock().unwrap();
            (s.seq, s.persisted_ceiling)
        };
        let mut session = Session::new(self.parts.config.clone(), self.parts.hooks.clone(), seq);
        let mut md: Option<Box<dyn MarketDataAdapter>> = match self.spec.settings.role {
            SessionRole::MarketData => self.venue.market_data(&self.spec.settings).ok(),
            SessionRole::Orders => None,
        };
        let mut oe: Option<Box<dyn OrderAdapter>> = match self.spec.settings.role {
            SessionRole::Orders => self.venue.orders(&self.spec.settings).ok(),
            SessionRole::MarketData => None,
        };
        let mut decoder = Decoder::new(DecodeOptions::default());
        let mut out = session.set_out_ceiling(Some(ceiling), Now::system());
        out.extend(session.on_connected(Now::system()));
        if let Some(md) = md.as_mut() {
            match md.subscribe(&self.spec.symbols) {
                Ok(reqs) => {
                    for r in reqs {
                        out.extend(session.send_app(r, Now::system()).unwrap_or_default());
                    }
                }
                Err(e) => warn!(session = %self.spec.name, error = %e, "cannot subscribe"),
            }
        }
        self.set_state("logon", None);
        let mut tick = tokio::time::interval(self.opts.tick);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut orders_rx = self.orders_rx.take();
        let end = loop {
            if let Some(end) = self.handle(out, &mut session, &mut md, &mut oe, &mut wr, fence, early).await {
                break end;
            }
            out = Vec::new();
            tokio::select! {
                biased;
                r = rd.read_buf(decoder.buffer_mut()) => {
                    match r {
                        Ok(0) => break ConnEnd::Disconnected("connection", "connection closed by venue".into()),
                        Err(e) => break ConnEnd::Disconnected("connection", format!("read: {e}")),
                        Ok(_) => loop {
                            match decoder.next_message() {
                                Ok(Some(msg)) => out.extend(session.on_message(msg, Now::system())),
                                Ok(None) => break,
                                Err(e) => warn!(session = %self.spec.name, error = %e, "decode"),
                            }
                        },
                    }
                }
                _ = tick.tick() => {
                    out.extend(session.on_tick(Now::system()));
                    {
                        let mut s = shared.lock().unwrap();
                        s.seq = session.seq();
                        s.last_progress = Instant::now();
                        if s.seq.next_out + self.opts.ceiling_block / 2 > s.persisted_ceiling {
                            s.wanted_ceiling = s.seq.next_out + self.opts.ceiling_block;
                            early.notify_one();
                        }
                    }
                    self.status.send_modify(|st| { st.next_in = session.seq().next_in; st.next_out = session.seq().next_out; });
                    if !fence.valid(self.base) {
                        warn!(session = %self.spec.name, "lease deadline passed: fencing ourselves off");
                        break ConnEnd::LeaseLost;
                    }
                    let now = Utc::now();
                    let sched = &self.parts.schedule;
                    let epoch_moved = sched.epoch(now) != shared.lock().unwrap().epoch;
                    if !sched.is_open(now) || epoch_moved {
                        out.extend(session.logout(Some("end of session"), Now::system()));
                        let _ = self.handle(std::mem::take(&mut out), &mut session, &mut md, &mut oe, &mut wr, fence, early).await;
                        break ConnEnd::Disconnected("schedule", "schedule: venue session ended".into());
                    }
                }
                Ok(()) = ceiling_rx.changed() => {
                    let c = *ceiling_rx.borrow_and_update();
                    out.extend(session.set_out_ceiling(Some(c), Now::system()));
                }
                Some(cmd) = recv_opt(&mut orders_rx) => {
                    if let Some(oe) = oe.as_mut() {
                        let msg = match &cmd {
                            OrderCommand::New(o) => oe.new_order(o, Utc::now()).map_err(|e| (Some(o.cl_ord_id.clone()), e)),
                            OrderCommand::Cancel(c) => oe.cancel(c, Utc::now()).map_err(|e| (Some(c.cl_ord_id.clone()), e)),
                            OrderCommand::Status { order, order_id } => oe.status_request(order, order_id.as_deref()).map_err(|e| (None, e)),
                        };
                        let is_status = matches!(cmd, OrderCommand::Status { .. });
                        match msg {
                            Ok(m) if session.is_ready() => out.extend(session.send_app(m, Now::system()).unwrap_or_default()),
                            Ok(_) if is_status => {}
                            Ok(_) => { let _ = self.order_events.send(reject(&cmd, "session not ready")); }
                            Err((_, e)) if is_status => debug!(session = %self.spec.name, error = %e, "no order status request on this venue"),
                            Err((id, e)) => { let _ = self.order_events.send(OrderEvent::Rejected { cl_ord_id: id, text: e.to_string() }); }
                        }
                    }
                }
                _ = lost_notify.notified() => {
                    out.extend(session.logout(Some("handing over"), Now::system()));
                    let _ = self.handle(std::mem::take(&mut out), &mut session, &mut md, &mut oe, &mut wr, fence, early).await;
                    break ConnEnd::LeaseLost;
                }
                _ = shutdown.changed() => {
                    out.extend(session.logout(Some("shutdown"), Now::system()));
                    let _ = self.handle(std::mem::take(&mut out), &mut session, &mut md, &mut oe, &mut wr, fence, early).await;
                    // Give the venue a moment to answer the Logout.
                    let _ = tokio::time::timeout(Duration::from_millis(500), rd.read_buf(decoder.buffer_mut())).await;
                    break ConnEnd::Shutdown;
                }
            }
            if lost.load(Ordering::Acquire) {
                out.extend(session.logout(Some("lease lost"), Now::system()));
                let _ =
                    self.handle(std::mem::take(&mut out), &mut session, &mut md, &mut oe, &mut wr, fence, early).await;
                break ConnEnd::LeaseLost;
            }
        };
        self.orders_rx = orders_rx;
        // Commands still queued were meant for this connection: refuse them, or they
        // would go out on a later one (or never).
        self.refuse_queued();
        session.on_disconnected();
        shared.lock().unwrap().seq = session.seq();
        let _ = wr.shutdown().await;
        end
    }

    /// Carries out session outputs. Returns `Some` when the connection must end.
    #[allow(clippy::too_many_arguments)]
    async fn handle(
        &self,
        out: Vec<Output>,
        session: &mut Session,
        md: &mut Option<Box<dyn MarketDataAdapter>>,
        oe: &mut Option<Box<dyn OrderAdapter>>,
        wr: &mut (impl AsyncWriteExt + Unpin),
        fence: &Fence,
        early: &Notify,
    ) -> Option<ConnEnd> {
        let mut queue: std::collections::VecDeque<Output> = out.into();
        let mut wrote = false;
        while let Some(o) = queue.pop_front() {
            match o {
                Output::Send { bytes, msg_type, seq } => {
                    if !fence.valid(self.base) {
                        return Some(ConnEnd::LeaseLost);
                    }
                    debug!(session = %self.spec.name, %msg_type, seq, "send");
                    if let Err(e) = wr.write_all(&bytes).await {
                        return Some(ConnEnd::Disconnected("connection", format!("write: {e}")));
                    }
                    wrote = true;
                }
                Output::Deliver(msg) => {
                    if let Some(md) = md.as_mut() {
                        for ev in md.on_message(&msg, Utc::now()) {
                            match ev {
                                MdEvent::Quote(q) => {
                                    if let Some(vt) = q.venue_time {
                                        let d = (q.recv_time - vt).num_microseconds().unwrap_or(0) as f64 / 1e6;
                                        self.wire_latency.observe(d);
                                    }
                                    self.hub.publish(q);
                                    self.status.send_modify(|s| s.quotes += 1);
                                }
                                MdEvent::Rejected { req_id, symbol, reason } => {
                                    warn!(session = %self.spec.name, %req_id, ?symbol, %reason, "subscription rejected");
                                    self.counters.subscription_rejects.fetch_add(1, Ordering::Relaxed);
                                    self.status.send_modify(|s| {
                                        s.last_error = Some(format!(
                                            "subscription {} rejected: {reason}",
                                            symbol.map(|s| s.to_string()).unwrap_or(req_id)
                                        ))
                                    });
                                }
                            }
                        }
                    }
                    if let Some(oe) = oe.as_mut()
                        && let Some(ev) = oe.on_message(&msg)
                    {
                        let _ = self.order_events.send(ev);
                    }
                }
                Output::Event(e) => {
                    self.count(&e);
                    match &e {
                        SessionEvent::Ready => {
                            info!(session = %self.spec.name, "ready");
                            self.status.send_modify(|s| {
                                s.state = "ready".into();
                                s.ready_since = Some(Utc::now());
                                s.last_error = None;
                            });
                            self.feed_status(true, "leader");
                        }
                        SessionEvent::PeerResendRequest { begin, end, lost_app_seqs } if !lost_app_seqs.is_empty() => {
                            warn!(session = %self.spec.name, begin, end, lost = lost_app_seqs.len(), "venue missed our messages; re-issuing subscriptions");
                            if let Some(md) = md.as_mut()
                                && let Ok(reqs) = md.resubscribe_all()
                            {
                                for r in reqs {
                                    queue.extend(session.send_app(r, Now::system()).unwrap_or_default());
                                }
                            }
                        }
                        SessionEvent::OutCeilingReached { .. } => early.notify_one(),
                        SessionEvent::Hint(h) => {
                            info!(session = %self.spec.name, hint = ?h, "venue hint: reconnecting");
                            queue.extend(session.logout(Some("venue maintenance"), Now::system()));
                        }
                        other => debug!(session = %self.spec.name, event = ?other, "session event"),
                    }
                    if let SessionEvent::LogonRejected { text } = &e {
                        if let Some(n) = text.as_deref().and_then(expected_seq_num)
                            && session.seq().next_out == n
                        {
                            info!(session = %self.spec.name, next_out = n, "venue named the MsgSeqNum it expects: the next Logon uses it");
                        }
                        self.status.send_modify(|s| {
                            s.last_error = Some(format!("logon rejected: {}", text.clone().unwrap_or_default()))
                        });
                    }
                }
                Output::Disconnect { reason } => {
                    if wrote {
                        let _ = wr.flush().await;
                    }
                    if let Some(md) = md.as_mut() {
                        md.reset();
                    }
                    return Some(ConnEnd::Disconnected(session_disconnect_reason(&reason), reason));
                }
            }
        }
        if wrote && let Err(e) = wr.flush().await {
            return Some(ConnEnd::Disconnected("connection", format!("flush: {e}")));
        }
        if session.state() == State::Disconnected {
            return Some(ConnEnd::Disconnected("protocol", "session closed".into()));
        }
        None
    }

    /// Refuses every order or cancel waiting in the channel ("session not ready"), and drops
    /// status requests: there is no session to send them on.
    fn refuse_queued(&mut self) {
        let Some(rx) = self.orders_rx.as_mut() else { return };
        while let Ok(cmd) = rx.try_recv() {
            if !matches!(cmd, OrderCommand::Status { .. }) {
                let _ = self.order_events.send(reject(&cmd, "session not ready"));
            }
        }
    }

    fn count(&self, e: &SessionEvent) {
        let c = &self.counters;
        let n = match e {
            SessionEvent::LoggedOn { .. } => &c.logons,
            SessionEvent::LogonRejected { .. } => &c.logon_rejects,
            SessionEvent::SeqTooLow { .. } => &c.seq_too_low,
            SessionEvent::SessionReject { .. } => &c.rejects,
            SessionEvent::GapDetected { .. } | SessionEvent::GapAccepted { .. } => &c.gaps,
            _ => return,
        };
        n.fetch_add(1, Ordering::Relaxed);
    }
}

fn reject(cmd: &OrderCommand, text: &str) -> OrderEvent {
    let id = match cmd {
        OrderCommand::New(o) => o.cl_ord_id.clone(),
        OrderCommand::Cancel(c) => c.cl_ord_id.clone(),
        OrderCommand::Status { order, .. } => order.cl_ord_id.clone(),
    };
    OrderEvent::Rejected { cl_ord_id: Some(id), text: text.into() }
}

async fn recv_opt(rx: &mut Option<mpsc::Receiver<OrderCommand>>) -> Option<OrderCommand> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Sleeps while still proving liveness to the renew loop.
async fn sleep_with_progress(d: Duration, shared: &Arc<Mutex<Shared>>) {
    let end = tokio::time::Instant::now() + d;
    loop {
        shared.lock().unwrap().last_progress = Instant::now();
        let now = tokio::time::Instant::now();
        if now >= end {
            return;
        }
        tokio::time::sleep((end - now).min(Duration::from_secs(1))).await;
    }
}

struct RenewCtx {
    coord: Arc<dyn Coordinator>,
    lease: String,
    shared: Arc<Mutex<Shared>>,
    fence: Arc<Fence>,
    base: Instant,
    lost: Arc<AtomicBool>,
    lost_notify: Arc<Notify>,
    early: Arc<Notify>,
    ceiling_tx: watch::Sender<u64>,
    hang_after: Duration,
    margin: Duration,
    stop: watch::Receiver<bool>,
}

async fn renew_loop(mut c: RenewCtx) {
    let timing = c.coord.timing();
    let mut tick = tokio::time::interval(timing.renew_every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let give_up = |c: &RenewCtx, why: &str| {
        warn!(lease = %c.lease, why, "stepping down");
        c.lost.store(true, Ordering::Release);
        c.lost_notify.notify_waiters();
        c.lost_notify.notify_one();
    };
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = c.early.notified() => {}
            _ = c.stop.changed() => return,
        }
        let (state, hung, handover) = {
            let s = c.shared.lock().unwrap();
            let state = LeaseState {
                epoch: s.epoch,
                next_in_floor: s.seq.next_in,
                next_out_ceiling: s.wanted_ceiling.max(s.persisted_ceiling),
            };
            (state, s.last_progress.elapsed() >= c.hang_after, s.handover)
        };
        if hung {
            // Our session loop is stuck: let the lease lapse so a standby takes over.
            give_up(&c, "session loop hung");
            return;
        }
        if handover {
            return;
        }
        let started = Instant::now();
        match tokio::time::timeout(timing.renew_every * 2, c.coord.renew(&c.lease, &state)).await {
            Ok(Ok(())) => {
                c.fence.extend(c.base, started + timing.duration - c.margin);
                {
                    let mut s = c.shared.lock().unwrap();
                    s.persisted_ceiling = state.next_out_ceiling;
                    s.persisted_epoch = state.epoch;
                }
                let _ = c.ceiling_tx.send(state.next_out_ceiling);
            }
            Ok(Err(CoordError::Lost(by))) => {
                give_up(&c, &format!("lease taken by {by}"));
                return;
            }
            Ok(Err(CoordError::Unavailable(e))) => {
                warn!(lease = %c.lease, error = %e, "renew failed");
                // Step down while the lease is still ours, so the Logout can go out.
                if c.fence.remaining(c.base) < timing.renew_every * 2 {
                    give_up(&c, "cannot renew the lease before it runs out");
                    return;
                }
            }
            Err(_) => {
                warn!(lease = %c.lease, "renew timed out");
                if c.fence.remaining(c.base) < timing.renew_every * 2 {
                    give_up(&c, "cannot renew the lease before it runs out");
                    return;
                }
            }
        }
    }
}

/// Builds the subscription message list for a set of symbols; exposed for tooling.
pub fn subscription_preview(
    venue: &dyn Venue,
    settings: &SessionSettings,
    symbols: &[Symbol],
) -> Result<Vec<OutMsg>, VenueError> {
    venue.market_data(settings)?.subscribe(symbols)
}

#[cfg(test)]
mod tests {
    use super::session_disconnect_reason;

    #[test]
    fn session_texts_sort_into_reasons() {
        // The texts `Session::disconnect` gives.
        for (text, reason) in [
            ("logout: end of day", "logout"),
            ("logout: ", "logout"),
            ("logon rejected: MsgSeqNum too low, expecting 4321 but received 1", "logon_rejected"),
            ("logon timeout", "timeout"),
            ("logout timeout", "timeout"),
            ("peer did not answer TestRequest", "timeout"),
            ("ResendRequest not answered", "timeout"),
            ("CompID problem", "protocol"),
            ("MsgSeqNum too low, expecting 9 but received 3", "protocol"),
            ("expected Logon, got 35=0", "protocol"),
        ] {
            assert_eq!(session_disconnect_reason(text), reason, "{text}");
        }
    }
}
