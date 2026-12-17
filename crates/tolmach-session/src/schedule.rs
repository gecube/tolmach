//! Venue trading hours and the FIX session "epoch".
//!
//! The epoch is the instant the current FIX session began: sequence numbers restart at 1
//! after it. A driver compares the epoch stored with its sequence numbers against
//! [`Schedule::epoch`] and resets when they differ.
//!
//! Some venues restart sequence numbers at a daily break without sending
//! ResetSeqNumFlag. A client whose schedule lacks that break keeps the old numbers, and
//! every Logon after the break fails with "MsgSeqNum too low". Model the break with
//! [`Schedule::with_daily_break`] and [`Schedule::resetting_at_break`].

use chrono::{DateTime, Datelike, Duration, NaiveDate, NaiveTime, TimeZone, Utc, Weekday};
use chrono_tz::Tz;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WeeklyWindow {
    pub start_day: Weekday,
    pub start_time: NaiveTime,
    pub end_day: Weekday,
    pub end_time: NaiveTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DailyBreak {
    pub start: NaiveTime,
    pub end: NaiveTime,
    /// Days (in the schedule's time zone) on which the break happens.
    pub days: Vec<Weekday>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Schedule {
    pub tz: Tz,
    /// `None`: always open (crypto).
    pub weekly: Option<WeeklyWindow>,
    pub daily_break: Option<DailyBreak>,
    /// Sequence numbers restart after each daily break.
    pub reset_at_break: bool,
}

impl Schedule {
    /// Open around the clock, never resets by schedule.
    pub fn always() -> Self {
        Self { tz: chrono_tz::UTC, weekly: None, daily_break: None, reset_at_break: false }
    }

    /// Spot FX week without a reset: Sunday 17:05 to Friday 17:00 New York.
    pub fn fx_week() -> Self {
        let t = |h, m| NaiveTime::from_hms_opt(h, m, 0).unwrap();
        Self {
            tz: chrono_tz::America::New_York,
            weekly: Some(WeeklyWindow {
                start_day: Weekday::Sun,
                start_time: t(17, 5),
                end_day: Weekday::Fri,
                end_time: t(17, 0),
            }),
            daily_break: None,
            reset_at_break: false,
        }
    }

    /// Open from `start_day start_time` to `end_day end_time` every week, in `tz`.
    pub fn weekly(tz: Tz, start_day: Weekday, start_time: NaiveTime, end_day: Weekday, end_time: NaiveTime) -> Self {
        Self {
            tz,
            weekly: Some(WeeklyWindow { start_day, start_time, end_day, end_time }),
            daily_break: None,
            reset_at_break: false,
        }
    }

    /// Adds a daily break on `days` (local to the schedule's time zone).
    pub fn with_daily_break(mut self, start: NaiveTime, end: NaiveTime, days: &[Weekday]) -> Self {
        self.daily_break = Some(DailyBreak { start, end, days: days.to_vec() });
        self
    }

    /// Sequence numbers restart after every daily break.
    pub fn resetting_at_break(mut self) -> Self {
        self.reset_at_break = true;
        self
    }

    fn at(&self, d: NaiveDate, t: NaiveTime) -> DateTime<Utc> {
        let local = d.and_time(t);
        match self.tz.from_local_datetime(&local).earliest() {
            Some(x) => x.with_timezone(&Utc),
            // Inside a DST gap: the hour does not exist, take the instant after it.
            None => self.tz.from_local_datetime(&(local + Duration::hours(1))).earliest().unwrap().with_timezone(&Utc),
        }
    }

    fn local_date(&self, t: DateTime<Utc>) -> NaiveDate {
        t.with_timezone(&self.tz).date_naive()
    }

    /// Most recent weekly open at or before `t`.
    fn last_week_start(&self, w: &WeeklyWindow, t: DateTime<Utc>) -> DateTime<Utc> {
        let today = self.local_date(t);
        (0..=7)
            .map(|back| today - Duration::days(back))
            .filter(|d| d.weekday() == w.start_day)
            .map(|d| self.at(d, w.start_time))
            .find(|s| *s <= t)
            .expect("a week start within 8 days")
    }

    fn week_end_after(&self, w: &WeeklyWindow, start: DateTime<Utc>) -> DateTime<Utc> {
        let d0 = self.local_date(start);
        (0..=7)
            .map(|fwd| d0 + Duration::days(fwd))
            .filter(|d| d.weekday() == w.end_day)
            .map(|d| self.at(d, w.end_time))
            .find(|e| *e > start)
            .expect("a week end within 8 days")
    }

    fn break_around(&self, b: &DailyBreak, t: DateTime<Utc>) -> Option<(DateTime<Utc>, DateTime<Utc>)> {
        let today = self.local_date(t);
        [today, today - Duration::days(1)]
            .into_iter()
            .filter(|d| b.days.contains(&d.weekday()))
            .map(|d| {
                let s = self.at(d, b.start);
                let mut e = self.at(d, b.end);
                if e <= s {
                    e = self.at(d + Duration::days(1), b.end);
                }
                (s, e)
            })
            .find(|(s, e)| *s <= t && t < *e)
    }

    fn last_break_end(&self, b: &DailyBreak, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let today = self.local_date(t);
        (0..=8)
            .map(|back| today - Duration::days(back))
            .filter(|d| b.days.contains(&d.weekday()))
            .map(|d| {
                let s = self.at(d, b.start);
                let e = self.at(d, b.end);
                if e <= s { self.at(d + Duration::days(1), b.end) } else { e }
            })
            .find(|e| *e <= t)
    }

    pub fn is_open(&self, t: DateTime<Utc>) -> bool {
        if let Some(w) = &self.weekly {
            let start = self.last_week_start(w, t);
            if t >= self.week_end_after(w, start) {
                return false;
            }
        }
        if let Some(b) = &self.daily_break {
            if self.break_around(b, t).is_some() {
                return false;
            }
        }
        true
    }

    /// Start of the FIX session that `t` belongs to; `None` for a schedule that never resets.
    pub fn epoch(&self, t: DateTime<Utc>) -> Option<DateTime<Utc>> {
        let week = self.weekly.as_ref().map(|w| self.last_week_start(w, t));
        let brk = match (&self.daily_break, self.reset_at_break) {
            (Some(b), true) => self.last_break_end(b, t),
            _ => None,
        };
        match (week, brk) {
            (Some(w), Some(b)) => Some(w.max(b)),
            (w, b) => w.or(b),
        }
    }

    /// When the venue next opens, if it is closed at `t` (otherwise `t`).
    pub fn next_open(&self, t: DateTime<Utc>) -> DateTime<Utc> {
        if self.is_open(t) {
            return t;
        }
        if let Some(b) = &self.daily_break {
            if let Some((_, end)) = self.break_around(b, t) {
                if self.is_open(end) {
                    return end;
                }
            }
        }
        if let Some(w) = &self.weekly {
            let today = self.local_date(t);
            if let Some(s) = (0..=8)
                .map(|fwd| today + Duration::days(fwd))
                .filter(|d| d.weekday() == w.start_day)
                .map(|d| self.at(d, w.start_time))
                .find(|s| *s > t)
            {
                return s;
            }
        }
        t + Duration::seconds(10)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn utc(s: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc)
    }

    fn hms(h: u32, m: u32, s: u32) -> NaiveTime {
        NaiveTime::from_hms_opt(h, m, s).unwrap()
    }

    /// An FX venue that closes for five minutes at the New York roll, Monday to Thursday,
    /// and restarts sequence numbers after each break.
    fn daily_reset_venue() -> Schedule {
        use Weekday::*;
        Schedule::weekly(chrono_tz::America::New_York, Sun, hms(17, 5, 0), Fri, hms(17, 0, 0))
            .with_daily_break(hms(17, 0, 0), hms(17, 5, 0), &[Mon, Tue, Wed, Thu])
            .resetting_at_break()
    }

    #[test]
    fn daily_break_with_reset_moves_the_epoch() {
        let s = daily_reset_venue();
        // Wednesday 2026-12-16, 17:00 New York = 22:00Z (EST).
        let before = utc("2026-12-16T21:59:59Z");
        assert!(s.is_open(before));
        assert_eq!(s.epoch(before), Some(utc("2026-12-15T22:05:00Z")), "Tuesday's break");
        assert!(!s.is_open(utc("2026-12-16T22:02:00Z")), "inside the break");
        let after = utc("2026-12-16T22:05:01Z");
        assert!(s.is_open(after));
        assert_eq!(s.epoch(after), Some(utc("2026-12-16T22:05:00Z")), "a new FIX session: reset to 1");
        assert_eq!(s.next_open(utc("2026-12-16T22:02:00Z")), utc("2026-12-16T22:05:00Z"));
    }

    #[test]
    fn week_boundaries_and_dst() {
        let s = daily_reset_venue();
        assert!(!s.is_open(utc("2026-12-19T12:00:00Z")), "Saturday");
        assert!(!s.is_open(utc("2026-12-20T22:04:59Z")), "Sunday before 17:05 EST");
        let sunday_open = utc("2026-12-20T22:05:00Z");
        assert!(s.is_open(sunday_open));
        assert_eq!(s.epoch(utc("2026-12-21T03:00:00Z")), Some(sunday_open));
        assert_eq!(s.next_open(utc("2026-12-19T12:00:00Z")), sunday_open);
        assert!(!s.is_open(utc("2026-12-18T22:00:00Z")), "Friday 17:00 EST closes the week");
        assert!(s.is_open(utc("2026-12-21T03:00:00Z")), "no break on Sunday night");
        // July: New York is on EDT (UTC-4), so the break is at 21:00Z.
        assert!(!s.is_open(utc("2026-07-15T21:02:00Z")));
        assert!(s.is_open(utc("2026-07-15T22:00:05Z")));
        assert_eq!(s.epoch(utc("2026-07-15T21:30:00Z")), Some(utc("2026-07-15T21:05:00Z")));
    }

    #[test]
    fn break_without_reset_keeps_the_weekly_epoch() {
        use Weekday::*;
        let s = Schedule::fx_week().with_daily_break(hms(17, 0, 0), hms(17, 5, 0), &[Mon, Tue, Wed, Thu]);
        assert!(!s.is_open(utc("2026-12-16T22:02:00Z")));
        assert_eq!(s.epoch(utc("2026-12-17T04:34:00Z")), Some(utc("2026-12-13T22:05:00Z")));
    }

    #[test]
    fn always_open_never_resets() {
        let s = Schedule::always();
        assert!(s.is_open(utc("2026-12-19T12:00:00Z")));
        assert_eq!(s.epoch(utc("2026-12-19T12:00:00Z")), None);
    }

    #[test]
    fn fx_week_resets_weekly_only() {
        let s = Schedule::fx_week();
        assert_eq!(s.epoch(utc("2026-12-17T04:34:00Z")), Some(utc("2026-12-13T22:05:00Z")));
        assert!(s.is_open(utc("2026-12-16T22:00:05Z")), "no daily break");
    }
}
