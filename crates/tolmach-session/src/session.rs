use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use chrono::{DateTime, Utc};
use tolmach_fix::{EncodeOptions, Message, OutMsg, Precision, Tag, encode, format_utc_timestamp, tags};

/// The current time, both clocks: monotonic for timers, wall for SendingTime.
#[derive(Clone, Copy, Debug)]
pub struct Now {
    pub mono: Instant,
    pub wall: DateTime<Utc>,
}

impl Now {
    pub fn system() -> Self {
        Self { mono: Instant::now(), wall: Utc::now() }
    }
    pub fn plus(self, d: Duration) -> Self {
        Self { mono: self.mono + d, wall: self.wall + chrono::Duration::from_std(d).unwrap() }
    }
}

/// What to do when the peer's MsgSeqNum is higher than expected.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GapPolicy {
    /// Standard FIX: send ResendRequest, hold later messages until the gap is filled.
    RequestResend,
    /// Accept the jump and carry on. For venues without resend support (Binance), where
    /// a missed market data message is superseded by the next one anyway.
    Accept,
}

#[derive(Clone, Debug)]
pub struct SessionConfig {
    pub begin_string: String,
    pub sender_comp_id: String,
    pub target_comp_id: String,
    pub heartbeat: Duration,
    /// Send ResetSeqNumFlag=Y on every Logon and start both sides at 1 (LMAX, Binance).
    pub reset_on_logon: bool,
    pub gap_policy: GapPolicy,
    /// After Logon, hold application messages until the peer has sent its first message
    /// or this much time has passed. A peer that expects a lower MsgSeqNum from us asks
    /// for a resend right after its Logon; anything we sent before that answer would be
    /// swallowed by our own GapFill. Zero disables the wait.
    pub settle_after_logon: Duration,
    pub logon_timeout: Duration,
    pub logout_timeout: Duration,
    /// Give up on an outstanding ResendRequest after this long.
    pub resend_timeout: Duration,
    pub timestamp_precision: Precision,
    pub encode: EncodeOptions,
    /// Bound on messages held while a gap is being filled.
    pub max_queued_inbound: usize,
    /// Check 49/56 of every inbound message against our CompIDs.
    pub strict_comp_ids: bool,
}

impl SessionConfig {
    pub fn new(begin_string: &str, sender: &str, target: &str) -> Self {
        Self {
            begin_string: begin_string.into(),
            sender_comp_id: sender.into(),
            target_comp_id: target.into(),
            heartbeat: Duration::from_secs(30),
            reset_on_logon: false,
            gap_policy: GapPolicy::RequestResend,
            settle_after_logon: Duration::ZERO,
            logon_timeout: Duration::from_secs(10),
            logout_timeout: Duration::from_secs(5),
            resend_timeout: Duration::from_secs(30),
            timestamp_precision: Precision::Millis,
            encode: EncodeOptions::default(),
            max_queued_inbound: 100_000,
            strict_comp_ids: true,
        }
    }
}

/// What the hooks see when they decorate a Logon. Binance signs exactly these values.
pub struct LogonContext<'a> {
    pub begin_string: &'a str,
    pub msg_seq_num: u64,
    pub sending_time: &'a str,
    pub sender_comp_id: &'a str,
    pub target_comp_id: &'a str,
}

/// Venue code that runs inside the session layer.
pub trait SessionHooks: Send + Sync {
    /// Extra header fields for every outbound message (e.g. 50 SenderSubID, 128 DeliverToCompID).
    fn header(&self, _msg_type: &str) -> Vec<(Tag, Vec<u8>)> {
        Vec::new()
    }
    /// Adds authentication to the Logon: 553/554, a signature, venue flags.
    fn decorate_logon(&self, _logon: &mut OutMsg, _ctx: &LogonContext<'_>) -> Result<(), String> {
        Ok(())
    }
    /// Lets the venue flag messages with session meaning that standard FIX lacks
    /// (Binance News 35=B: maintenance, reconnect soon).
    fn inspect(&self, _msg: &Message) -> Option<Hint> {
        None
    }
}

/// Hooks for a venue with no session-level quirks.
pub struct NoHooks;
impl SessionHooks for NoHooks {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hint {
    /// The venue announced a disconnect; open a new session before it happens.
    ReconnectSoon { reason: String },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqNums {
    /// Next MsgSeqNum we expect from the peer.
    pub next_in: u64,
    /// Next MsgSeqNum we will send.
    pub next_out: u64,
}

impl Default for SeqNums {
    fn default() -> Self {
        Self { next_in: 1, next_out: 1 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum State {
    Disconnected,
    /// Logon sent, waiting for the peer's.
    AwaitingLogon,
    /// Logged on. Application traffic flows once [`Session::is_ready`].
    LoggedOn,
    /// Logout sent, waiting for the peer's.
    LoggingOut,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    /// Write these bytes to the connection.
    Send {
        bytes: Bytes,
        seq: u64,
        msg_type: String,
    },
    /// An application message, in sequence order.
    Deliver(Message),
    Event(SessionEvent),
    /// Close the connection.
    Disconnect {
        reason: String,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum SessionEvent {
    LoggedOn {
        peer_seq: u64,
        reset: bool,
    },
    /// Logged on, no gap outstanding, settle window over: application traffic flows.
    Ready,
    /// The peer answered our Logon with a Logout, or with a Reject that names the MsgSeqNum
    /// it expects. When the text names a number above ours ([`expected_seq_num`]), the
    /// session has already taken it as `next_out`, so the next Logon goes out at it (except
    /// under `reset_on_logon`, where every Logon starts at 1).
    LogonRejected {
        text: Option<String>,
    },
    LoggedOut {
        text: Option<String>,
        by_peer: bool,
    },
    SeqTooLow {
        expected: u64,
        received: u64,
    },
    GapDetected {
        expected: u64,
        received: u64,
    },
    GapAccepted {
        expected: u64,
        received: u64,
    },
    GapFilled {
        next_in: u64,
    },
    /// The peer asked us to resend; we answered with a GapFill. Application messages we
    /// sent in that range are listed: the peer will not process them, so the owner must
    /// issue them again (market data subscriptions) or reconcile (orders).
    PeerResendRequest {
        begin: u64,
        end: u64,
        lost_app_seqs: Vec<u64>,
    },
    SessionReject {
        ref_seq: Option<u64>,
        reason: Option<String>,
        text: Option<String>,
    },
    /// Sending is paused until the driver raises the out-ceiling (see HA in ARCHITECTURE.md).
    OutCeilingReached {
        next_out: u64,
    },
    Hint(Hint),
    /// Queued application messages dropped because the connection ended before Ready.
    DroppedPending {
        count: usize,
    },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SendError {
    #[error("session is not connected")]
    NotConnected,
}

#[derive(Debug)]
struct Gap {
    /// One past the highest MsgSeqNum seen while the gap is open.
    until: u64,
    requested_at: Instant,
}

/// Per-connection state; dropped on disconnect.
#[derive(Debug)]
struct Conn {
    logon_sent_at: Instant,
    logged_on: bool,
    ready: bool,
    settle_until: Option<Instant>,
    peer_spoke_after_logon: bool,
    last_sent: Instant,
    last_recv: Instant,
    test_req: Option<(String, Instant)>,
    test_req_counter: u64,
    gap: Option<Gap>,
    queued: BTreeMap<u64, Message>,
    processed_ahead: BTreeSet<u64>,
    pending_app: VecDeque<OutMsg>,
    held: VecDeque<OutMsg>,
    ceiling_reported: bool,
    app_seqs_sent: Vec<u64>,
    logout_sent_at: Option<Instant>,
}

impl Conn {
    fn new(now: Instant) -> Self {
        Self {
            logon_sent_at: now,
            logged_on: false,
            ready: false,
            settle_until: None,
            peer_spoke_after_logon: false,
            last_sent: now,
            last_recv: now,
            test_req: None,
            test_req_counter: 0,
            gap: None,
            queued: BTreeMap::new(),
            processed_ahead: BTreeSet::new(),
            pending_app: VecDeque::new(),
            held: VecDeque::new(),
            ceiling_reported: false,
            app_seqs_sent: Vec::new(),
            logout_sent_at: None,
        }
    }
}

/// Reads the MsgSeqNum a peer expects from the Text (58) of its refusal of our Logon, worded
/// the common way: "MsgSeqNum too low, expecting 12 but received 1". That is the number after
/// "expecting" in a text that says "MsgSeqNum too low", in any case. `None` for any other
/// text, and for 0.
pub fn expected_seq_num(text: &str) -> Option<u64> {
    let lower = text.to_ascii_lowercase();
    let rest = &lower[lower.find("msgseqnum too low")?..];
    let rest = &rest[rest.find("expecting")? + "expecting".len()..];
    let rest = rest.trim_start_matches([' ', ':']);
    let end = rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len());
    rest[..end].parse::<u64>().ok().filter(|n| *n >= 1)
}

/// One FIX session (one pair of CompIDs), sans-IO.
pub struct Session {
    cfg: SessionConfig,
    hooks: Arc<dyn SessionHooks>,
    seq: SeqNums,
    out_ceiling: Option<u64>,
    state: State,
    conn: Option<Conn>,
    out: Vec<Output>,
}

impl Session {
    pub fn new(cfg: SessionConfig, hooks: Arc<dyn SessionHooks>, seq: SeqNums) -> Self {
        Self { cfg, hooks, seq, out_ceiling: None, state: State::Disconnected, conn: None, out: Vec::new() }
    }

    pub fn config(&self) -> &SessionConfig {
        &self.cfg
    }
    pub fn state(&self) -> State {
        self.state
    }
    pub fn seq(&self) -> SeqNums {
        self.seq
    }
    pub fn is_ready(&self) -> bool {
        self.conn.as_ref().is_some_and(|c| c.ready) && self.state == State::LoggedOn
    }
    /// When the peer last sent anything; drives the HA watchdog.
    pub fn last_received(&self) -> Option<Instant> {
        self.conn.as_ref().map(|c| c.last_recv)
    }

    /// Replaces sequence numbers. Only between connections.
    pub fn set_seq(&mut self, seq: SeqNums) {
        debug_assert_eq!(self.state, State::Disconnected);
        self.seq = seq;
    }

    /// Caps outbound MsgSeqNum: messages at or above the ceiling wait until it is raised.
    /// The HA driver persists the ceiling before raising it, so a successor that starts
    /// from the persisted ceiling can never reuse a number we sent.
    pub fn set_out_ceiling(&mut self, ceiling: Option<u64>, now: Now) -> Vec<Output> {
        self.out_ceiling = ceiling;
        if let Some(c) = self.conn.as_mut() {
            c.ceiling_reported = false;
            let held: Vec<OutMsg> = c.held.drain(..).collect();
            for m in held {
                self.send(m, now);
            }
        }
        self.take()
    }

    pub fn out_ceiling(&self) -> Option<u64> {
        self.out_ceiling
    }

    /// The transport is up: send Logon.
    pub fn on_connected(&mut self, now: Now) -> Vec<Output> {
        self.conn = Some(Conn::new(now.mono));
        self.state = State::AwaitingLogon;
        if self.cfg.reset_on_logon {
            self.seq = SeqNums::default();
        }
        let mut logon =
            OutMsg::new("A").with(tags::ENCRYPT_METHOD, 0).with(tags::HEART_BT_INT, self.cfg.heartbeat.as_secs());
        if self.cfg.reset_on_logon {
            logon.push(tags::RESET_SEQ_NUM_FLAG, "Y");
        }
        self.send(logon, now);
        self.take()
    }

    /// The transport is gone. Per-connection state is dropped; sequence numbers stay.
    pub fn on_disconnected(&mut self) -> Vec<Output> {
        if let Some(c) = self.conn.take() {
            let count = c.pending_app.len();
            if count > 0 {
                self.event(SessionEvent::DroppedPending { count });
            }
        }
        self.state = State::Disconnected;
        self.take()
    }

    /// Queues an application message; it goes out once the session is ready.
    pub fn send_app(&mut self, msg: OutMsg, now: Now) -> Result<Vec<Output>, SendError> {
        let Some(c) = self.conn.as_mut() else { return Err(SendError::NotConnected) };
        if matches!(self.state, State::Disconnected | State::LoggingOut) {
            return Err(SendError::NotConnected);
        }
        if c.ready {
            self.send(msg, now);
        } else {
            c.pending_app.push_back(msg);
        }
        Ok(self.take())
    }

    /// Starts a graceful logout.
    pub fn logout(&mut self, text: Option<&str>, now: Now) -> Vec<Output> {
        match self.state {
            State::LoggedOn | State::AwaitingLogon => {
                let mut m = OutMsg::new("5");
                if let Some(t) = text {
                    m.push(tags::TEXT, t);
                }
                self.send(m, now);
                self.state = State::LoggingOut;
                if let Some(c) = self.conn.as_mut() {
                    c.logout_sent_at = Some(now.mono);
                }
            }
            State::LoggingOut => {}
            State::Disconnected => {}
        }
        self.take()
    }

    pub fn on_tick(&mut self, now: Now) -> Vec<Output> {
        let hb = self.cfg.heartbeat;
        let Some(c) = self.conn.as_ref() else { return Vec::new() };
        match self.state {
            State::AwaitingLogon => {
                if now.mono.duration_since(c.logon_sent_at) >= self.cfg.logon_timeout {
                    self.disconnect("logon timeout");
                }
            }
            State::LoggingOut => {
                if c.logout_sent_at.is_some_and(|t| now.mono.duration_since(t) >= self.cfg.logout_timeout) {
                    self.disconnect("logout timeout");
                }
            }
            State::LoggedOn => {
                let test_overdue = c.test_req.as_ref().is_some_and(|(_, at)| now.mono.duration_since(*at) >= hb);
                let need_test = c.test_req.is_none() && now.mono.duration_since(c.last_recv) >= hb + hb / 5;
                let resend_overdue =
                    c.gap.as_ref().is_some_and(|g| now.mono.duration_since(g.requested_at) >= self.cfg.resend_timeout);
                if test_overdue {
                    self.disconnect("peer did not answer TestRequest");
                    return self.take();
                }
                if resend_overdue {
                    self.disconnect("ResendRequest not answered");
                    return self.take();
                }
                if need_test {
                    let c = self.conn.as_mut().unwrap();
                    c.test_req_counter += 1;
                    let id = format!("TOLMACH-{}", c.test_req_counter);
                    c.test_req = Some((id.clone(), now.mono));
                    self.send(OutMsg::new("1").with(tags::TEST_REQ_ID, id), now);
                }
                if self.conn.as_ref().is_some_and(|c| now.mono.duration_since(c.last_sent) >= hb) {
                    self.send(OutMsg::new("0"), now);
                }
                self.maybe_ready(now);
            }
            State::Disconnected => {}
        }
        self.take()
    }

    pub fn on_message(&mut self, msg: Message, now: Now) -> Vec<Output> {
        let Some(c) = self.conn.as_mut() else { return Vec::new() };
        c.last_recv = now.mono;
        if msg.msg_type() == "0"
            && let (Some((id, _)), Some(got)) = (&c.test_req, msg.get(tags::TEST_REQ_ID))
            && id == got
        {
            c.test_req = None;
        }
        // Any inbound traffic proves liveness for the TestRequest we may have sent.
        if c.test_req.is_some() && msg.msg_type() != "0" {
            c.test_req = None;
        }
        if let Some(h) = self.hooks.inspect(&msg) {
            self.event(SessionEvent::Hint(h));
        }
        if self.cfg.strict_comp_ids
            && (msg.get(tags::SENDER_COMP_ID) != Some(self.cfg.target_comp_id.as_str())
                || msg.get(tags::TARGET_COMP_ID) != Some(self.cfg.sender_comp_id.as_str()))
        {
            self.send(OutMsg::new("5").with(tags::TEXT, "CompID problem"), now);
            self.disconnect("CompID problem");
            return self.take();
        }
        let Some(seq) = msg.seq_num() else {
            self.disconnect("message without MsgSeqNum");
            return self.take();
        };
        if self.state == State::AwaitingLogon {
            self.on_logon_reply(msg, seq, now);
            return self.take();
        }
        if let Some(c) = self.conn.as_mut() {
            c.peer_spoke_after_logon = true;
        }
        let mt = msg.msg_type().to_string();

        // SequenceReset-Reset ignores MsgSeqNum.
        if mt == "4" && !msg.get_flag(tags::GAP_FILL_FLAG) {
            if let Some(n) = msg.get_u64(tags::NEW_SEQ_NO) {
                self.seq.next_in = n;
                self.drain(now);
            }
            self.maybe_ready(now);
            return self.take();
        }
        if seq < self.seq.next_in {
            if msg.is_poss_dup() {
                return self.take();
            }
            let expected = self.seq.next_in;
            self.event(SessionEvent::SeqTooLow { expected, received: seq });
            let text = format!("MsgSeqNum too low, expecting {expected} but received {seq}");
            self.send(OutMsg::new("5").with(tags::TEXT, &text), now);
            self.disconnect(&text);
            return self.take();
        }
        if seq > self.seq.next_in {
            self.on_gap(msg, seq, &mt, now);
            return self.take();
        }
        self.seq.next_in += 1;
        self.process(msg, now);
        self.drain(now);
        self.maybe_ready(now);
        self.take()
    }

    fn on_logon_reply(&mut self, msg: Message, seq: u64, now: Now) {
        let text = msg.get(tags::TEXT).map(str::to_string);
        let expected = text.as_deref().and_then(expected_seq_num);
        // A Logout answering our Logon is a refusal; so is a Reject of it for its MsgSeqNum.
        let refused = match msg.msg_type() {
            "A" => false,
            "5" => true,
            "3" if expected.is_some() => true,
            other => {
                self.disconnect(&format!("expected Logon, got 35={other}"));
                return;
            }
        };
        if refused {
            if let Some(n) = expected
                && !self.cfg.reset_on_logon
                && n > self.seq.next_out
            {
                // The peer expects a higher number than ours: our numbers are behind (a cold
                // start, or another client used the CompID). Take its number, or every Logon
                // would be refused the same way.
                self.seq.next_out = n;
            }
            self.event(SessionEvent::LogonRejected { text: text.clone() });
            self.disconnect(&format!("logon rejected: {}", text.unwrap_or_default()));
            return;
        }
        let peer_reset = msg.get_flag(tags::RESET_SEQ_NUM_FLAG);
        if peer_reset {
            self.seq.next_in = seq;
            if !self.cfg.reset_on_logon {
                // The peer reset both sides; our Logon counts as 1.
                self.seq.next_out = 2;
            }
        }
        if seq < self.seq.next_in {
            let expected = self.seq.next_in;
            self.event(SessionEvent::SeqTooLow { expected, received: seq });
            let text = format!("MsgSeqNum too low, expecting {expected} but received {seq}");
            self.send(OutMsg::new("5").with(tags::TEXT, &text), now);
            self.disconnect(&text);
            return;
        }
        self.state = State::LoggedOn;
        // A venue that keeps sequence numbers asks for a resend right after its Logon when
        // ours are ahead of what it expects (a message lost in flight, a successor starting
        // at the persisted ceiling), possibly in a later read than its Logon. Whatever we
        // send before that answer falls inside our own GapFill and is skipped. Without a
        // settle window, wait for the venue's next message and ask for one at once.
        let probe = self.cfg.settle_after_logon.is_zero() && !self.cfg.reset_on_logon && !peer_reset;
        let settle = if probe { self.cfg.heartbeat } else { self.cfg.settle_after_logon };
        let c = self.conn.as_mut().unwrap();
        c.logged_on = true;
        c.settle_until = (!settle.is_zero()).then(|| now.mono + settle);
        self.event(SessionEvent::LoggedOn { peer_seq: seq, reset: peer_reset });
        if probe {
            self.send(OutMsg::new("1").with(tags::TEST_REQ_ID, "TOLMACH-LOGON"), now);
        }
        if seq == self.seq.next_in {
            self.seq.next_in += 1;
        } else {
            // Logon ahead of what we expect: handled now, counted when the gap closes.
            let expected = self.seq.next_in;
            match self.cfg.gap_policy {
                GapPolicy::Accept => {
                    self.event(SessionEvent::GapAccepted { expected, received: seq });
                    self.seq.next_in = seq + 1;
                }
                GapPolicy::RequestResend => {
                    let c = self.conn.as_mut().unwrap();
                    c.processed_ahead.insert(seq);
                    self.open_gap(expected, seq, now);
                }
            }
        }
        self.maybe_ready(now);
    }

    fn on_gap(&mut self, msg: Message, seq: u64, mt: &str, now: Now) {
        let expected = self.seq.next_in;
        if self.cfg.gap_policy == GapPolicy::Accept {
            self.event(SessionEvent::GapAccepted { expected, received: seq });
            self.seq.next_in = seq + 1;
            self.process(msg, now);
            self.maybe_ready(now);
            return;
        }
        match mt {
            // Must be answered even out of order, or both sides wait for each other.
            "2" => {
                self.conn.as_mut().unwrap().processed_ahead.insert(seq);
                self.process(msg, now);
            }
            "5" => {
                self.process(msg, now);
                return;
            }
            _ => {
                let c = self.conn.as_mut().unwrap();
                if c.queued.len() >= self.cfg.max_queued_inbound {
                    self.disconnect("too many messages queued behind a gap");
                    return;
                }
                c.queued.insert(seq, msg);
            }
        }
        self.open_gap(expected, seq, now);
    }

    fn open_gap(&mut self, expected: u64, seen: u64, now: Now) {
        let c = self.conn.as_mut().unwrap();
        match c.gap.as_mut() {
            Some(g) => g.until = g.until.max(seen + 1),
            None => {
                c.gap = Some(Gap { until: seen + 1, requested_at: now.mono });
                self.event(SessionEvent::GapDetected { expected, received: seen });
                self.send(OutMsg::new("2").with(tags::BEGIN_SEQ_NO, expected).with(tags::END_SEQ_NO, 0), now);
            }
        }
    }

    /// Processes queued messages that are now in order, then closes the gap if it can.
    fn drain(&mut self, now: Now) {
        loop {
            let next = self.seq.next_in;
            let Some(c) = self.conn.as_mut() else { return };
            if c.processed_ahead.remove(&next) {
                self.seq.next_in += 1;
                continue;
            }
            if let Some(m) = c.queued.remove(&next) {
                self.seq.next_in += 1;
                self.process(m, now);
                continue;
            }
            break;
        }
        let next = self.seq.next_in;
        let Some(c) = self.conn.as_mut() else { return };
        // A GapFill may have jumped past messages we were holding.
        c.queued.retain(|s, _| *s >= next);
        c.processed_ahead.retain(|s| *s >= next);
        if c.gap.as_ref().is_some_and(|g| next >= g.until) && c.queued.is_empty() {
            c.gap = None;
            self.event(SessionEvent::GapFilled { next_in: next });
        }
    }

    fn process(&mut self, msg: Message, now: Now) {
        match msg.msg_type() {
            "0" => {}
            "1" => {
                let id = msg.get(tags::TEST_REQ_ID).unwrap_or("").to_string();
                self.send(OutMsg::new("0").with(tags::TEST_REQ_ID, id), now);
            }
            "2" => self.on_resend_request(&msg, now),
            "3" => {
                self.event(SessionEvent::SessionReject {
                    ref_seq: msg.get_u64(tags::REF_SEQ_NUM),
                    reason: msg.get(tags::SESSION_REJECT_REASON).map(str::to_string),
                    text: msg.get(tags::TEXT).map(str::to_string),
                });
                self.out.push(Output::Deliver(msg));
            }
            "4" => {
                // GapFill in order (Reset mode is handled before sequence checks).
                if let Some(n) = msg.get_u64(tags::NEW_SEQ_NO)
                    && n > self.seq.next_in
                {
                    self.seq.next_in = n;
                }
            }
            "5" => {
                let text = msg.get(tags::TEXT).map(str::to_string);
                if self.state != State::LoggingOut {
                    self.send(OutMsg::new("5"), now);
                }
                let by_peer = self.state != State::LoggingOut;
                self.event(SessionEvent::LoggedOut { text: text.clone(), by_peer });
                self.disconnect(&format!("logout: {}", text.unwrap_or_default()));
            }
            "A" => {
                self.send(OutMsg::new("5").with(tags::TEXT, "unexpected Logon"), now);
                self.disconnect("unexpected Logon while logged on");
            }
            _ => self.out.push(Output::Deliver(msg)),
        }
    }

    fn on_resend_request(&mut self, msg: &Message, now: Now) {
        let begin = msg.get_u64(tags::BEGIN_SEQ_NO).unwrap_or(1);
        let last_sent = self.seq.next_out.saturating_sub(1);
        let end = match msg.get_u64(tags::END_SEQ_NO) {
            Some(0) | None => last_sent,
            Some(e) => e.min(last_sent),
        };
        if begin == 0 || begin > end + 1 {
            return;
        }
        let lost: Vec<u64> = self
            .conn
            .as_ref()
            .map(|c| c.app_seqs_sent.iter().copied().filter(|s| *s >= begin && *s <= end).collect())
            .unwrap_or_default();
        // GapFill the whole range: we never replay application messages. Stale orders
        // must not reach a venue twice; subscriptions are re-issued by their owner.
        let gap_fill = OutMsg::new("4").with(tags::GAP_FILL_FLAG, "Y").with(tags::NEW_SEQ_NO, end + 1);
        self.send_with_seq(gap_fill, begin, true, now);
        self.event(SessionEvent::PeerResendRequest { begin, end, lost_app_seqs: lost });
    }

    fn maybe_ready(&mut self, now: Now) {
        let Some(c) = self.conn.as_mut() else { return };
        if self.state != State::LoggedOn || c.ready || !c.logged_on || c.gap.is_some() {
            return;
        }
        let settled = match c.settle_until {
            None => true,
            Some(t) => c.peer_spoke_after_logon || now.mono >= t,
        };
        if !settled {
            return;
        }
        c.ready = true;
        let pending: Vec<OutMsg> = c.pending_app.drain(..).collect();
        self.event(SessionEvent::Ready);
        for m in pending {
            self.send(m, now);
        }
    }

    fn send(&mut self, msg: OutMsg, now: Now) {
        let seq = self.seq.next_out;
        if let Some(ceiling) = self.out_ceiling
            && seq >= ceiling
            && msg.msg_type != "A"
        {
            if let Some(c) = self.conn.as_mut() {
                c.held.push_back(msg);
                if !c.ceiling_reported {
                    c.ceiling_reported = true;
                    self.event(SessionEvent::OutCeilingReached { next_out: seq });
                }
            }
            return;
        }
        self.seq.next_out += 1;
        self.send_with_seq(msg, seq, false, now);
    }

    fn send_with_seq(&mut self, mut msg: OutMsg, seq: u64, poss_dup: bool, now: Now) {
        let sending_time = format_utc_timestamp(now.wall, self.cfg.timestamp_precision);
        let mut header: Vec<(Tag, Vec<u8>)> = vec![
            (tags::SENDER_COMP_ID, self.cfg.sender_comp_id.clone().into_bytes()),
            (tags::TARGET_COMP_ID, self.cfg.target_comp_id.clone().into_bytes()),
        ];
        header.extend(self.hooks.header(&msg.msg_type));
        header.push((tags::MSG_SEQ_NUM, seq.to_string().into_bytes()));
        if poss_dup {
            header.push((tags::POSS_DUP_FLAG, b"Y".to_vec()));
        }
        header.push((tags::SENDING_TIME, sending_time.clone().into_bytes()));
        if poss_dup {
            header.push((tags::ORIG_SENDING_TIME, sending_time.clone().into_bytes()));
        }
        if msg.msg_type == "A" {
            let ctx = LogonContext {
                begin_string: &self.cfg.begin_string,
                msg_seq_num: seq,
                sending_time: &sending_time,
                sender_comp_id: &self.cfg.sender_comp_id,
                target_comp_id: &self.cfg.target_comp_id,
            };
            if let Err(e) = self.hooks.decorate_logon(&mut msg, &ctx) {
                self.disconnect(&format!("cannot build Logon: {e}"));
                return;
            }
        }
        let bytes = encode(&self.cfg.begin_string, &header, &msg, &self.cfg.encode);
        if let Some(c) = self.conn.as_mut() {
            c.last_sent = now.mono;
            if !msg.is_admin() {
                c.app_seqs_sent.push(seq);
            }
        }
        self.out.push(Output::Send { bytes, seq, msg_type: msg.msg_type });
    }

    /// The engine sorts `reason` into a metrics label by its wording (`logout: …`, `logon
    /// rejected…`, `… timeout`, `did not answer`, `not answered`): keep those words when
    /// changing a text.
    fn disconnect(&mut self, reason: &str) {
        if self.state == State::Disconnected {
            return;
        }
        self.state = State::Disconnected;
        if let Some(c) = self.conn.take()
            && !c.pending_app.is_empty()
        {
            self.event(SessionEvent::DroppedPending { count: c.pending_app.len() });
        }
        self.out.push(Output::Disconnect { reason: reason.to_string() });
    }

    fn event(&mut self, e: SessionEvent) {
        self.out.push(Output::Event(e));
    }

    fn take(&mut self) -> Vec<Output> {
        std::mem::take(&mut self.out)
    }
}

#[cfg(test)]
mod tests;
