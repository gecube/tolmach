use super::*;
use chrono::TimeZone;
use tolmach_fix::{DecodeOptions, Decoder, message_from_pipes};

const ME: &str = "CLIENT";
const PEER: &str = "VENUE";

fn t0() -> Now {
    Now { mono: Instant::now(), wall: Utc.with_ymd_and_hms(2026, 12, 17, 4, 30, 0).unwrap() }
}

fn cfg() -> SessionConfig {
    SessionConfig::new("FIX.4.3", ME, PEER)
}

/// A venue that wants SenderSubID and DeliverToCompID on every message.
struct DeskHooks;
impl SessionHooks for DeskHooks {
    fn header(&self, _: &str) -> Vec<(Tag, Vec<u8>)> {
        vec![(50, b"DESK1".to_vec()), (128, b"ROUTE1".to_vec())]
    }
    fn decorate_logon(&self, m: &mut OutMsg, _: &LogonContext<'_>) -> Result<(), String> {
        m.push(553, "user").push(554, "pass");
        Ok(())
    }
}

fn session(cfg: SessionConfig, seq: SeqNums) -> Session {
    Session::new(cfg, Arc::new(DeskHooks), seq)
}

fn peer(mt: &str, seq: u64, extra: &str) -> Message {
    message_from_pipes(&format!(
        "8=FIX.4.3|35={mt}|34={seq}|49={PEER}|52=20261217-04:30:55.095|56={ME}|57=DESK1|{extra}"
    ))
}

/// Decodes what the session sent, in order.
fn sent(out: &[Output]) -> Vec<Message> {
    out.iter()
        .filter_map(|o| match o {
            Output::Send { bytes, .. } => {
                let mut d = Decoder::new(DecodeOptions::default());
                d.feed(bytes);
                Some(d.next_message().unwrap().unwrap())
            }
            _ => None,
        })
        .collect()
}

fn events(out: &[Output]) -> Vec<SessionEvent> {
    out.iter()
        .filter_map(|o| match o {
            Output::Event(e) => Some(e.clone()),
            _ => None,
        })
        .collect()
}

fn disconnect_reason(out: &[Output]) -> Option<String> {
    out.iter().find_map(|o| match o {
        Output::Disconnect { reason } => Some(reason.clone()),
        _ => None,
    })
}

fn subscribe(id: &str, sym: &str) -> OutMsg {
    OutMsg::new("V")
        .with(262, id)
        .with(263, 1)
        .with(264, 5)
        .with(265, 0)
        .with(267, 2)
        .with(269, 0)
        .with(269, 1)
        .with(146, 1)
        .with(55, sym)
        .with(460, 4)
}

#[test]
fn logon_carries_auth_and_venue_header() {
    let mut s = session(cfg(), SeqNums { next_in: 1, next_out: 1 });
    let out = s.on_connected(t0());
    let m = &sent(&out)[0];
    assert_eq!(m.msg_type(), "A");
    assert_eq!(m.get(49), Some(ME));
    assert_eq!(m.get(50), Some("DESK1"));
    assert_eq!(m.get(128), Some("ROUTE1"));
    assert_eq!(m.get(108), Some("30"));
    assert_eq!(m.get(553), Some("user"));
    assert!(!m.has(141), "no reset unless configured");
    assert_eq!(s.state(), State::AwaitingLogon);
}

#[test]
fn happy_path_then_app_message() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    let out = s.on_message(peer("A", 1, "98=0|108=30|"), t0());
    // Logged on; ready once the venue speaks again, which the TestRequest asks for.
    assert!(!events(&out).contains(&SessionEvent::Ready));
    let probe = &sent(&out)[0];
    assert_eq!((probe.msg_type(), probe.seq_num(), probe.get(112)), ("1", Some(2), Some("TOLMACH-LOGON")));
    let out = s.on_message(peer("0", 2, "112=TOLMACH-LOGON|"), t0());
    assert!(events(&out).contains(&SessionEvent::Ready));
    let out = s.send_app(subscribe("1", "EUR/USD"), t0()).unwrap();
    let m = &sent(&out)[0];
    assert_eq!((m.msg_type(), m.seq_num()), ("V", Some(3)));
    assert_eq!(s.seq(), SeqNums { next_in: 3, next_out: 4 });
}

#[test]
fn heartbeat_test_request_and_peer_silence() {
    let mut s = session(cfg(), SeqNums::default());
    let t = t0();
    s.on_connected(t);
    s.on_message(peer("A", 1, "108=30|"), t);
    let out = s.on_tick(t.plus(Duration::from_secs(30)));
    assert_eq!(sent(&out).iter().map(|m| m.msg_type().to_string()).collect::<Vec<_>>(), ["0"]);
    let out = s.on_tick(t.plus(Duration::from_secs(36)));
    let tr = &sent(&out)[0];
    assert_eq!(tr.msg_type(), "1");
    let id = tr.get(112).unwrap().to_string();
    // Answered: no disconnect.
    let out = s.on_message(peer("0", 2, &format!("112={id}|")), t.plus(Duration::from_secs(37)));
    assert!(disconnect_reason(&out).is_none());
    // Silence again, TestRequest unanswered for a heartbeat: disconnect.
    s.on_tick(t.plus(Duration::from_secs(74)));
    let out = s.on_tick(t.plus(Duration::from_secs(104)));
    assert_eq!(disconnect_reason(&out).as_deref(), Some("peer did not answer TestRequest"));
}

#[test]
fn answers_test_request() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    s.on_message(peer("A", 1, ""), t0());
    let out = s.on_message(peer("1", 2, "112=ping-7|"), t0());
    let hb = &sent(&out)[0];
    assert_eq!((hb.msg_type(), hb.get(112)), ("0", Some("ping-7")));
}

#[test]
fn gap_is_requested_held_and_filled_in_order() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    s.on_message(peer("A", 1, ""), t0());
    let out = s.on_message(peer("W", 4, "55=EUR/USD|"), t0());
    let rr = &sent(&out)[0];
    assert_eq!((rr.msg_type(), rr.get(7), rr.get(16)), ("2", Some("2"), Some("0")));
    assert!(events(&out).contains(&SessionEvent::GapDetected { expected: 2, received: 4 }));
    assert!(!out.iter().any(|o| matches!(o, Output::Deliver(_))), "held until the gap closes");
    // Peer resends 2 as a GapFill to 3, then 3 for real.
    let out = s.on_message(peer("4", 2, "43=Y|123=Y|36=3|"), t0());
    assert!(!out.iter().any(|o| matches!(o, Output::Deliver(_))));
    let out = s.on_message(peer("W", 3, "55=GBP/USD|"), t0());
    let delivered: Vec<_> = out
        .iter()
        .filter_map(|o| match o {
            Output::Deliver(m) => m.get(55).map(str::to_string),
            _ => None,
        })
        .collect();
    assert_eq!(delivered, ["GBP/USD", "EUR/USD"]);
    assert!(events(&out).contains(&SessionEvent::GapFilled { next_in: 5 }));
}

#[test]
fn seq_too_low_logs_out_but_poss_dup_is_ignored() {
    let mut s = session(cfg(), SeqNums { next_in: 10, next_out: 1 });
    s.on_connected(t0());
    s.on_message(peer("A", 10, ""), t0());
    assert!(s.on_message(peer("W", 5, "43=Y|"), t0()).is_empty());
    let out = s.on_message(peer("W", 5, ""), t0());
    assert_eq!(sent(&out)[0].get(58), Some("MsgSeqNum too low, expecting 11 but received 5"));
    assert!(disconnect_reason(&out).is_some());
}

/// A venue that restarts sequence numbers at its daily break without ResetSeqNumFlag:
/// a client that kept the old next_in refuses every Logon after the break. The session
/// cannot know about the break, so it must refuse; the fix is the schedule-driven reset
/// in the driver (see schedule::tests::daily_break_with_reset_moves_the_epoch).
#[test]
fn stale_next_in_after_a_silent_venue_reset_refuses_the_logon() {
    let mut s = session(cfg(), SeqNums { next_in: 1_000_000, next_out: 700 });
    s.on_connected(t0());
    let out = s.on_message(peer("A", 4, "98=0|108=30|"), t0());
    assert!(events(&out).contains(&SessionEvent::SeqTooLow { expected: 1_000_000, received: 4 }));
    assert_eq!(sent(&out)[0].get(58), Some("MsgSeqNum too low, expecting 1000000 but received 4"));
}

/// Both sides out of step at once: we expect 100 but the venue logs on with 101, and the
/// venue expects 40 from us while we are at 700. A client that sends its 35=V right after
/// Logon loses them: the venue asks for a resend from 40, the client's GapFill covers the
/// 35=V, and no quotes ever come. Here the subscriptions wait until both resends are done.
#[test]
fn subscriptions_wait_for_both_resends() {
    let mut c = cfg();
    c.settle_after_logon = Duration::from_secs(2);
    let mut s = session(c, SeqNums { next_in: 100, next_out: 700 });
    let t = t0();
    s.on_connected(t); // Logon 700
    // The engine queues subscriptions as soon as the transport is up.
    assert!(s.send_app(subscribe("21", "EUR/USD"), t).unwrap().is_empty());
    assert!(s.send_app(subscribe("22", "USD/JPY"), t).unwrap().is_empty());

    let out = s.on_message(peer("A", 101, "98=0|108=30|"), t);
    let msgs = sent(&out);
    assert_eq!(msgs.len(), 1, "only our ResendRequest, no 35=V yet");
    assert_eq!((msgs[0].msg_type(), msgs[0].get(7)), ("2", Some("100")));

    let out = s.on_message(peer("2", 102, "7=40|16=0|"), t);
    let gf = &sent(&out)[0];
    assert_eq!(gf.msg_type(), "4");
    assert_eq!(gf.seq_num(), Some(40));
    assert_eq!(gf.get(123), Some("Y"));
    assert_eq!(gf.get(43), Some("Y"));
    let new_seq: u64 = gf.get(36).unwrap().parse().unwrap();
    assert!(!sent(&out).iter().any(|m| m.msg_type() == "V"), "still in a gap");
    assert!(matches!(
        events(&out).last(),
        Some(SessionEvent::PeerResendRequest { begin: 40, lost_app_seqs, .. }) if lost_app_seqs.is_empty()
    ));

    let out = s.on_message(peer("4", 100, "43=Y|122=20261217-04:30:55|36=103|123=Y|"), t);
    let vs: Vec<_> = sent(&out).into_iter().filter(|m| m.msg_type() == "V").collect();
    assert_eq!(vs.len(), 2, "subscriptions flushed once in step");
    assert!(vs.iter().all(|m| m.seq_num().unwrap() >= new_seq), "after our GapFill's NewSeqNo");
    assert_eq!(s.seq().next_in, 103);
    assert!(events(&out).contains(&SessionEvent::Ready));
}

/// Settle window: no gap on our side, but the peer expects a lower MsgSeqNum from us and
/// asks for a resend right after its Logon. The subscription must go out after our answer.
#[test]
fn settle_window_holds_app_messages_until_peer_speaks() {
    let mut c = cfg();
    c.settle_after_logon = Duration::from_secs(2);
    let mut s = session(c, SeqNums { next_in: 1, next_out: 500 });
    let t = t0();
    s.on_connected(t);
    s.send_app(subscribe("1", "EUR/USD"), t).unwrap();
    let out = s.on_message(peer("A", 1, ""), t);
    assert!(sent(&out).is_empty(), "settling");
    let out = s.on_message(peer("2", 2, "7=1|16=0|"), t);
    let types: Vec<_> = sent(&out).iter().map(|m| m.msg_type().to_string()).collect();
    assert_eq!(types, ["4", "V"]);
}

#[test]
fn settle_window_expires_without_peer_traffic() {
    let mut c = cfg();
    c.settle_after_logon = Duration::from_secs(2);
    let mut s = session(c, SeqNums::default());
    let t = t0();
    s.on_connected(t);
    s.send_app(subscribe("1", "EUR/USD"), t).unwrap();
    s.on_message(peer("A", 1, ""), t);
    assert!(sent(&s.on_tick(t.plus(Duration::from_secs(1)))).is_empty());
    let out = s.on_tick(t.plus(Duration::from_secs(2)));
    assert_eq!(sent(&out)[0].msg_type(), "V");
}

#[test]
fn resend_request_reports_lost_subscriptions() {
    let mut s = session(cfg(), SeqNums::default());
    let t = t0();
    s.on_connected(t);
    s.on_message(peer("A", 1, ""), t);
    s.on_message(peer("0", 2, "112=TOLMACH-LOGON|"), t);
    let v = sent(&s.send_app(subscribe("1", "EUR/USD"), t).unwrap())[0].seq_num().unwrap();
    let out = s.on_message(peer("2", 3, &format!("7={v}|16=0|")), t);
    assert!(events(&out).contains(&SessionEvent::PeerResendRequest { begin: v, end: v, lost_app_seqs: vec![v] }));
}

/// Our numbers are ahead of what the venue expects (a message lost in flight before a
/// reconnect, or a successor starting at the persisted ceiling). The venue accepts the Logon,
/// answers with its own and asks for a resend one message later. An order sent as soon as
/// the session says ready must not get a number inside the GapFill that answers it: the venue
/// would skip the order.
#[test]
fn an_order_sent_once_ready_is_never_inside_our_own_gapfill() {
    let mut s = session(cfg(), SeqNums { next_in: 1, next_out: 10 });
    let t = t0();
    assert_eq!(sent(&s.on_connected(t))[0].seq_num(), Some(10));
    let order = || OutMsg::new("D").with(11, "ORDER-1").with(55, "EUR/USD").with(54, 1).with(38, 1000).with(40, 1);
    s.on_message(peer("A", 1, "98=0|108=30|"), t);
    let mut order_seq = None;
    if s.is_ready() {
        order_seq = sent(&s.send_app(order(), t).unwrap())[0].seq_num();
    }
    // The venue last processed 4 from us: it asks for 5 onwards.
    let out = s.on_message(peer("2", 2, "7=5|16=0|"), t);
    let gap_fill = &sent(&out)[0];
    assert_eq!((gap_fill.msg_type(), gap_fill.seq_num(), gap_fill.get(123)), ("4", Some(5), Some("Y")));
    let new_seq_no = gap_fill.get_u64(36).unwrap();
    if order_seq.is_none() {
        assert!(s.is_ready(), "ready once the venue has spoken after its Logon");
        order_seq = sent(&s.send_app(order(), t).unwrap())[0].seq_num();
    }
    let order_seq = order_seq.unwrap();
    assert!(
        order_seq >= new_seq_no,
        "the order at {order_seq} is inside our GapFill to {new_seq_no}: the venue skips it"
    );
}

#[test]
fn binance_style_gap_is_accepted_without_resend() {
    let mut c = SessionConfig::new("FIX.4.4", "TOLMACH1", "SPOT");
    c.gap_policy = GapPolicy::Accept;
    c.reset_on_logon = true;
    let mut s = Session::new(c, Arc::new(NoHooks), SeqNums { next_in: 99, next_out: 99 });
    let t = t0();
    let logon = &sent(&s.on_connected(t))[0];
    assert_eq!((logon.seq_num(), logon.get(141)), (Some(1), Some("Y")));
    let m = |mt: &str, seq: u64| {
        message_from_pipes(&format!("8=FIX.4.4|35={mt}|34={seq}|49=SPOT|52=20240612-08:52:21.636837|56=TOLMACH1|"))
    };
    s.on_message(m("A", 1), t);
    let out = s.on_message(m("X", 5), t);
    assert!(sent(&out).is_empty(), "no ResendRequest: Binance does not support it");
    assert!(out.iter().any(|o| matches!(o, Output::Deliver(_))));
    assert_eq!(s.seq().next_in, 6);
}

#[test]
fn out_ceiling_holds_and_releases() {
    let mut s = session(cfg(), SeqNums::default());
    let t = t0();
    s.set_out_ceiling(Some(4), t);
    s.on_connected(t); // 1
    s.on_message(peer("A", 1, ""), t); // TestRequest 2
    s.on_message(peer("0", 2, "112=TOLMACH-LOGON|"), t);
    assert_eq!(sent(&s.send_app(subscribe("1", "A"), t).unwrap()).len(), 1); // 3
    let out = s.send_app(subscribe("2", "B"), t).unwrap(); // 4 would hit the ceiling
    assert!(sent(&out).is_empty());
    assert!(events(&out).contains(&SessionEvent::OutCeilingReached { next_out: 4 }));
    let out = s.set_out_ceiling(Some(1000), t);
    assert_eq!(sent(&out)[0].seq_num(), Some(4));
}

#[test]
fn logon_rejected_by_logout() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    let out = s.on_message(peer("5", 1, "58=ACCESS_DENIED|"), t0());
    assert!(events(&out).contains(&SessionEvent::LogonRejected { text: Some("ACCESS_DENIED".into()) }));
    assert!(disconnect_reason(&out).unwrap().contains("ACCESS_DENIED"));
    assert_eq!(s.state(), State::Disconnected);
}

#[test]
fn expected_seq_num_reads_the_common_wording() {
    assert_eq!(expected_seq_num("MsgSeqNum too low, expecting 4321 but received 1"), Some(4321));
    assert_eq!(expected_seq_num("msgseqnum TOO LOW, Expecting: 12"), Some(12));
    assert_eq!(expected_seq_num("Logon rejected: MsgSeqNum too low, expecting 7 but received 3"), Some(7));
    assert_eq!(expected_seq_num("MsgSeqNum too low, expecting 0 but received 1"), None);
    assert_eq!(expected_seq_num("MsgSeqNum too low"), None);
    assert_eq!(expected_seq_num("expecting 12"), None, "only for a MsgSeqNum too low");
    assert_eq!(expected_seq_num("MsgSeqNum too high, expecting 12 but received 20"), None);
    assert_eq!(expected_seq_num("MsgSeqNum too low, expecting 99999999999999999999999"), None);
}

#[test]
fn logon_refused_for_a_low_seq_num_takes_the_expected_number() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    let text = "MsgSeqNum too low, expecting 4321 but received 1";
    let out = s.on_message(peer("5", 90210, &format!("58={text}|")), t0());
    assert!(events(&out).contains(&SessionEvent::LogonRejected { text: Some(text.into()) }));
    assert_eq!(s.state(), State::Disconnected);
    assert_eq!(s.seq(), SeqNums { next_in: 1, next_out: 4321 }, "next_in stays: the resend fills it");

    // The next connection logs on at the expected number.
    let out = s.on_connected(t0());
    assert_eq!(sent(&out)[0].seq_num(), Some(4321));
    s.on_message(peer("A", 90211, "98=0|108=30|"), t0());
    assert_eq!(s.state(), State::LoggedOn);
}

#[test]
fn logon_refused_by_a_reject_naming_the_expected_number() {
    let mut s = session(cfg(), SeqNums { next_in: 5, next_out: 3 });
    s.on_connected(t0());
    let out = s.on_message(peer("3", 5, "45=3|58=MsgSeqNum too low, expecting 40 but received 3|"), t0());
    assert!(matches!(events(&out)[..], [SessionEvent::LogonRejected { .. }]));
    assert_eq!(s.seq().next_out, 40);

    // A Reject that names no number is still a protocol error before Logon.
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    let out = s.on_message(peer("3", 1, "45=1|58=Required tag missing|"), t0());
    assert!(disconnect_reason(&out).unwrap().contains("expected Logon, got 35=3"));
    assert_eq!(s.seq().next_out, 2);
}

#[test]
fn logon_refusal_never_lowers_next_out_and_is_ignored_under_reset_on_logon() {
    let mut s = session(cfg(), SeqNums { next_in: 1, next_out: 500 });
    s.on_connected(t0());
    s.on_message(peer("5", 1, "58=MsgSeqNum too low, expecting 20 but received 500|"), t0());
    assert_eq!(s.seq().next_out, 501, "a lower number is not taken");

    let mut c = cfg();
    c.reset_on_logon = true;
    let mut s = session(c, SeqNums::default());
    s.on_connected(t0());
    s.on_message(peer("5", 1, "58=MsgSeqNum too low, expecting 20 but received 1|"), t0());
    assert_eq!(s.seq().next_out, 2, "every Logon starts at 1 under reset_on_logon");
}

#[test]
fn peer_reset_on_logon_resets_both_sides() {
    let mut s = session(cfg(), SeqNums { next_in: 50, next_out: 70 });
    s.on_connected(t0());
    s.on_message(peer("A", 1, "141=Y|"), t0());
    assert_eq!(s.seq(), SeqNums { next_in: 2, next_out: 2 });
}

#[test]
fn comp_id_mismatch_disconnects() {
    let mut s = session(cfg(), SeqNums::default());
    s.on_connected(t0());
    let wrong = message_from_pipes("8=FIX.4.3|35=A|34=1|49=someone.else|56=CLIENT|52=20261217-04:30:55|");
    let out = s.on_message(wrong, t0());
    assert_eq!(disconnect_reason(&out).as_deref(), Some("CompID problem"));
}

#[test]
fn graceful_logout_round_trip() {
    let mut s = session(cfg(), SeqNums::default());
    let t = t0();
    s.on_connected(t);
    s.on_message(peer("A", 1, ""), t);
    let out = s.logout(Some("bye"), t);
    assert_eq!(sent(&out)[0].msg_type(), "5");
    let out = s.on_message(peer("5", 2, ""), t);
    assert!(events(&out).contains(&SessionEvent::LoggedOut { text: None, by_peer: false }));
    assert!(sent(&out).is_empty(), "no second Logout");
    assert!(disconnect_reason(&out).is_some());
}

#[test]
fn send_app_when_disconnected_is_an_error() {
    let mut s = session(cfg(), SeqNums::default());
    assert_eq!(s.send_app(subscribe("1", "A"), t0()).unwrap_err(), SendError::NotConnected);
}
