use chrono::{DateTime, NaiveDateTime, Utc};

/// Fractional-second precision of a UTCTimestamp.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Precision {
    Seconds,
    #[default]
    Millis,
    Micros,
    Nanos,
}

/// Formats `YYYYMMDD-HH:MM:SS[.sss[sss[sss]]]`.
pub fn format_utc_timestamp(t: DateTime<Utc>, p: Precision) -> String {
    let fmt = match p {
        Precision::Seconds => "%Y%m%d-%H:%M:%S",
        Precision::Millis => "%Y%m%d-%H:%M:%S%.3f",
        Precision::Micros => "%Y%m%d-%H:%M:%S%.6f",
        Precision::Nanos => "%Y%m%d-%H:%M:%S%.9f",
    };
    t.format(fmt).to_string()
}

/// Parses a UTCTimestamp with 0, 3, 6 or 9 fractional digits (venues differ).
pub fn parse_utc_timestamp(s: &str) -> Option<DateTime<Utc>> {
    let fmt = if s.contains('.') { "%Y%m%d-%H:%M:%S%.f" } else { "%Y%m%d-%H:%M:%S" };
    NaiveDateTime::parse_from_str(s, fmt).ok().map(|n| n.and_utc())
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Timelike};

    #[test]
    fn formats_each_precision() {
        let t = Utc.with_ymd_and_hms(2026, 12, 17, 4, 34, 25).unwrap().with_nanosecond(660_123_456).unwrap();
        assert_eq!(format_utc_timestamp(t, Precision::Seconds), "20261217-04:34:25");
        assert_eq!(format_utc_timestamp(t, Precision::Millis), "20261217-04:34:25.660");
        assert_eq!(format_utc_timestamp(t, Precision::Micros), "20261217-04:34:25.660123");
        assert_eq!(format_utc_timestamp(t, Precision::Nanos), "20261217-04:34:25.660123456");
    }

    #[test]
    fn parses_venue_variants() {
        // LMAX sends millis, Binance micros.
        for s in ["20261217-04:34:25", "20261217-04:34:25.660", "20240612-08:52:21.636837"] {
            assert!(parse_utc_timestamp(s).is_some(), "{s}");
        }
        let t = parse_utc_timestamp("20240612-08:52:21.636837").unwrap();
        assert_eq!(t.nanosecond(), 636_837_000);
        assert!(parse_utc_timestamp("garbage").is_none());
    }
}
