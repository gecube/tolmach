//! Metrics without a metrics dependency: a lock-free histogram rendered in the Prometheus text
//! format, and the counters of a venue session's life.

use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};

/// Seconds. Covers in-process fan-out (sub-millisecond) to venue-side conflation (seconds).
pub const LATENCY_BUCKETS: &[f64] =
    &[0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0];

#[derive(Debug)]
pub struct Histogram {
    bounds: &'static [f64],
    counts: Vec<AtomicU64>,
    count: AtomicU64,
    /// Sum in nanoseconds (integer, so it can be atomic).
    sum_ns: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new(LATENCY_BUCKETS)
    }
}

impl Histogram {
    pub fn new(bounds: &'static [f64]) -> Self {
        Self {
            bounds,
            counts: (0..bounds.len()).map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum_ns: AtomicU64::new(0),
        }
    }

    /// Records one observation in seconds. Negative values (clock skew) count as zero.
    pub fn observe(&self, seconds: f64) {
        let s = seconds.max(0.0);
        if let Some(i) = self.bounds.iter().position(|b| s <= *b) {
            self.counts[i].fetch_add(1, Ordering::Relaxed);
        }
        self.count.fetch_add(1, Ordering::Relaxed);
        self.sum_ns.fetch_add((s * 1e9) as u64, Ordering::Relaxed);
    }

    pub fn count(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }

    /// Appends `name_bucket`, `name_sum`, `name_count` lines with `labels` (`a="b",c="d"`).
    pub fn render(&self, out: &mut String, name: &str, labels: &str) {
        let sep = if labels.is_empty() { "" } else { "," };
        let mut cumulative = 0;
        for (b, c) in self.bounds.iter().zip(&self.counts) {
            cumulative += c.load(Ordering::Relaxed);
            let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"{b}\"}} {cumulative}");
        }
        let total = self.count();
        let _ = writeln!(out, "{name}_bucket{{{labels}{sep}le=\"+Inf\"}} {total}");
        let braces = if labels.is_empty() { String::new() } else { format!("{{{labels}}}") };
        let _ = writeln!(out, "{name}_sum{braces} {}", self.sum_ns.load(Ordering::Relaxed) as f64 / 1e9);
        let _ = writeln!(out, "{name}_count{braces} {total}");
    }
}

/// Why a connection to the venue ended, as the `reason` label of
/// `tolmach_session_disconnects_total`:
///
/// * `connect`: the TCP or TLS connection could not be opened;
/// * `connection`: the venue closed it, or a read or write failed;
/// * `schedule`: the venue's session ended by its schedule (a daily break, the weekly close);
/// * `logout`: the venue logged us out;
/// * `logon_rejected`: the venue refused our Logon;
/// * `timeout`: the venue did not answer a Logon, Logout, TestRequest or ResendRequest in time;
/// * `protocol`: the session broke off for any other protocol error;
/// * `lease`: this replica lost or handed over the lease;
/// * `shutdown`: the gateway is stopping.
pub const DISCONNECT_REASONS: [&str; 9] =
    ["connect", "connection", "schedule", "logout", "logon_rejected", "timeout", "protocol", "lease", "shutdown"];

/// Events in the life of one venue session, counted while this replica runs it.
#[derive(Debug, Default)]
pub struct SessionCounters {
    /// Logons the venue accepted.
    pub logons: AtomicU64,
    /// Logons the venue refused.
    pub logon_rejects: AtomicU64,
    /// Messages from the venue with a MsgSeqNum below the one expected.
    pub seq_too_low: AtomicU64,
    /// Session-level Rejects (35=3) from the venue.
    pub rejects: AtomicU64,
    /// Inbound sequence gaps (we asked for a resend, or jumped where the venue allows it).
    pub gaps: AtomicU64,
    /// Sequence numbers restarted at 1 because the schedule began a new FIX session.
    pub seq_resets: AtomicU64,
    /// Market data subscriptions the venue rejected.
    pub subscription_rejects: AtomicU64,
    disconnects: [AtomicU64; DISCONNECT_REASONS.len()],
}

impl SessionCounters {
    /// Counts one ended connection; `reason` is one of [`DISCONNECT_REASONS`].
    pub fn disconnected(&self, reason: &str) {
        let at = |r: &str| DISCONNECT_REASONS.iter().position(|x| *x == r);
        let i = at(reason).or_else(|| at("protocol")).expect("protocol is a listed reason");
        self.disconnects[i].fetch_add(1, Ordering::Relaxed);
    }

    /// Ended connections per reason, every reason listed (zeros included).
    pub fn disconnects(&self) -> impl Iterator<Item = (&'static str, u64)> + '_ {
        DISCONNECT_REASONS.iter().zip(&self.disconnects).map(|(r, c)| (*r, c.load(Ordering::Relaxed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cumulative_buckets_and_overflow() {
        let h = Histogram::default();
        h.observe(0.0002);
        h.observe(0.003);
        h.observe(0.003);
        h.observe(9.0); // above the last bound: only in +Inf
        h.observe(-1.0); // skewed clocks
        let mut s = String::new();
        h.render(&mut s, "x_seconds", "session=\"a\"");
        assert!(s.contains("x_seconds_bucket{session=\"a\",le=\"0.0001\"} 1"), "{s}");
        assert!(s.contains("x_seconds_bucket{session=\"a\",le=\"0.0025\"} 2"));
        assert!(s.contains("x_seconds_bucket{session=\"a\",le=\"0.005\"} 4"));
        assert!(s.contains("x_seconds_bucket{session=\"a\",le=\"+Inf\"} 5"));
        assert!(s.contains("x_seconds_count{session=\"a\"} 5"));
    }

    #[test]
    fn disconnects_by_reason() {
        let c = SessionCounters::default();
        c.disconnected("schedule");
        c.disconnected("schedule");
        c.disconnected("logout");
        c.disconnected("no such reason"); // counted, as a protocol error
        let d: Vec<_> = c.disconnects().collect();
        assert_eq!(d.len(), DISCONNECT_REASONS.len());
        assert!(d.contains(&("schedule", 2)));
        assert!(d.contains(&("logout", 1)));
        assert!(d.contains(&("protocol", 1)));
        assert!(d.contains(&("connect", 0)));
    }
}
