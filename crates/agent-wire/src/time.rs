//! Go's `time.Time` on the wire and in the SQLite store: RFC 3339 with
//! nanoseconds, zero value `0001-01-01T00:00:00Z`.
//!
//! System clock and local timezone helpers (`Time::now`, `Time::now_utc`,
//! `Time::local`) are gated behind the opt-in `clock` feature so zero-I/O
//! display/wire clients link `jiff` without `tz-system`.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::{Add, Sub};
use std::time::Duration;

use jiff::civil::Date;
use jiff::tz::Offset;
use jiff::{SignedDuration, Timestamp};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A Go `time.Time`: an instant with the offset it is formatted in.
/// Equality, ordering, and hashing compare instants (UTC), matching Go's
/// `Equal`, `Before`, and `After`.
#[derive(Clone, Copy)]
pub struct Time {
    ts: Timestamp,
    offset: Offset,
}

fn zero_timestamp() -> Timestamp {
    Offset::UTC
        .to_timestamp(Date::constant(1, 1, 1).at(0, 0, 0, 0))
        .expect("year 1 is a valid UTC timestamp")
}

impl PartialEq for Time {
    fn eq(&self, other: &Self) -> bool {
        self.ts == other.ts
    }
}

impl Eq for Time {}

impl PartialOrd for Time {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Time {
    fn cmp(&self, other: &Self) -> Ordering {
        self.ts.cmp(&other.ts)
    }
}

impl Hash for Time {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.ts.hash(state);
    }
}

impl Default for Time {
    fn default() -> Self {
        Self::zero()
    }
}

/// A timestamp Go's RFC 3339 parser refuses.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError(pub String);

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "parsing time {:?} as \"2006-01-02T15:04:05Z07:00\": cannot parse",
            self.0
        )
    }
}

impl std::error::Error for ParseError {}

/// For `#[serde(skip_serializing_if = ...)]`: Go's `omitzero` on a time.
pub fn is_zero(t: &Time) -> bool {
    t.is_zero()
}

impl Time {
    /// Go's zero time, `0001-01-01T00:00:00Z`.
    pub fn zero() -> Self {
        Self {
            ts: zero_timestamp(),
            offset: Offset::UTC,
        }
    }

    /// `time.Now()`: now, in the local zone's offset.
    #[cfg(feature = "clock")]
    pub fn now() -> Self {
        let z = jiff::ZonedDateTime::now();
        Self {
            ts: z.timestamp(),
            offset: z.offset(),
        }
    }

    /// Current UTC instant.
    #[cfg(feature = "clock")]
    pub fn now_utc() -> Self {
        Self::from_utc(Timestamp::now())
    }

    /// Construct from a `jiff::Timestamp` in UTC.
    pub fn from_utc(ts: Timestamp) -> Self {
        Self {
            ts,
            offset: Offset::UTC,
        }
    }

    /// Construct from a `jiff::Timestamp` and display offset.
    pub fn from_timestamp_offset(ts: Timestamp, offset: Offset) -> Self {
        Self { ts, offset }
    }

    /// Underlying UTC instant.
    pub fn timestamp(&self) -> Timestamp {
        self.ts
    }

    /// Offset this time formats in.
    pub fn offset(&self) -> Offset {
        self.offset
    }

    /// Return the same instant formatted in `offset`.
    pub fn with_offset(self, offset: Offset) -> Self {
        Self {
            ts: self.ts,
            offset,
        }
    }

    /// `time.Date(..., time.UTC)`.
    pub fn date_utc(
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        min: u32,
        sec: u32,
        nsec: u32,
    ) -> Self {
        let dt = Date::new(year as i16, month as i8, day as i8)
            .expect("valid UTC date")
            .at(hour as i8, min as i8, sec as i8, nsec as i32);
        let ts = Offset::UTC.to_timestamp(dt).expect("valid UTC timestamp");
        Self {
            ts,
            offset: Offset::UTC,
        }
    }

    /// `t.IsZero()`.
    pub fn is_zero(&self) -> bool {
        self.ts == zero_timestamp()
    }

    /// `t.Equal(u)`.
    pub fn equal(&self, other: &Self) -> bool {
        self == other
    }

    /// `t.After(u)`.
    pub fn after(&self, other: &Self) -> bool {
        self > other
    }

    /// `t.Before(u)`.
    pub fn before(&self, other: &Self) -> bool {
        self < other
    }

    /// `t.UTC()`.
    pub fn utc(&self) -> Self {
        Self {
            ts: self.ts,
            offset: Offset::UTC,
        }
    }

    /// `t.Local()`.
    #[cfg(feature = "clock")]
    pub fn local(&self) -> Self {
        let z = self.ts.to_zoned_datetime(jiff::tz::TimeZone::system());
        Self {
            ts: self.ts,
            offset: z.offset(),
        }
    }

    /// `t.Truncate(time.Second)` for whole seconds.
    pub fn truncate_seconds(&self) -> Self {
        let secs = self.ts.as_nanosecond().div_euclid(1_000_000_000) as i64;
        Self {
            ts: Timestamp::from_second(secs).unwrap_or(self.ts),
            offset: self.offset,
        }
    }

    /// `t.Format(time.RFC3339)` — whole seconds, in the time's own offset.
    pub fn format_rfc3339(&self) -> String {
        self.format(Frac::None)
    }

    /// `t.Format(time.RFC3339Nano)`.
    pub fn format_rfc3339_nano(&self) -> String {
        self.format(Frac::Nano)
    }

    /// `t.Format("2006-01-02T15:04:05.000Z07:00")` (milliseconds, truncated).
    pub fn format_millis(&self) -> String {
        self.format(Frac::Millis)
    }

    fn format(&self, frac: Frac) -> String {
        use std::fmt::Write;
        let dt = self.offset.to_datetime(self.ts);
        let mut s = String::with_capacity(35);
        let year = dt.year();
        if year < 0 {
            s.push('-');
        }
        let _ = write!(
            s,
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}",
            year.unsigned_abs(),
            dt.month(),
            dt.day(),
            dt.hour(),
            dt.minute(),
            dt.second()
        );
        let nanos = (dt.subsec_nanosecond().unsigned_abs() % 1_000_000_000) as u64;
        match frac {
            Frac::None => {}
            Frac::Millis => {
                let _ = write!(s, ".{:03}", nanos / 1_000_000);
            }
            Frac::Nano => {
                if nanos != 0 {
                    let mut digits = format!("{nanos:09}");
                    while digits.ends_with('0') {
                        digits.pop();
                    }
                    s.push('.');
                    s.push_str(&digits);
                }
            }
        }
        push_offset(&mut s, self.offset.seconds());
        s
    }

    /// Empty string when zero, otherwise [`Self::format_rfc3339_nano`].
    pub fn format_or_empty(&self) -> String {
        if self.is_zero() {
            String::new()
        } else {
            self.format_rfc3339_nano()
        }
    }

    /// `time.Parse(time.RFC3339, s)` (accepting any number of fractional digits, keeping nine).
    pub fn parse_rfc3339(s: &str) -> Result<Self, ParseError> {
        parse_rfc3339_bytes(s.as_bytes()).ok_or_else(|| ParseError(s.to_string()))
    }

    /// Stored timestamp parser: returns [`Self::zero`] for anything that doesn't parse.
    pub fn parse_or_zero(s: &str) -> Self {
        Self::parse_rfc3339(s).unwrap_or_default()
    }

    /// Nanoseconds since the Unix epoch (`t.UnixNano()`).
    pub fn unix_nano(&self) -> i64 {
        i64::try_from(self.ts.as_nanosecond()).unwrap_or(i64::MIN)
    }
}

enum Frac {
    None,
    Millis,
    Nano,
}

fn push_offset(s: &mut String, offset_secs: i32) {
    use std::fmt::Write;
    if offset_secs == 0 {
        s.push('Z');
    } else {
        let mut zone = offset_secs / 60;
        if zone < 0 {
            s.push('-');
            zone = -zone;
        } else {
            s.push('+');
        }
        let _ = write!(s, "{:02}:{:02}", zone / 60, zone % 60);
    }
}

fn days_in(month: u32, year: i32) -> u32 {
    match month {
        2 => {
            if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) {
                29
            } else {
                28
            }
        }
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

fn parse_rfc3339_bytes(s: &[u8]) -> Option<Time> {
    let ok = std::cell::Cell::new(true);
    let parse_uint = |s: &[u8], min: i64, max: i64| -> i64 {
        let mut x: i64 = 0;
        for &c in s {
            if !c.is_ascii_digit() {
                ok.set(false);
                return min;
            }
            x = x * 10 + i64::from(c - b'0');
        }
        if x < min || max < x {
            ok.set(false);
            return min;
        }
        x
    };

    if s.len() < "2006-01-02T15:04:05".len() {
        return None;
    }
    let year = parse_uint(&s[0..4], 0, 9999);
    let month = parse_uint(&s[5..7], 1, 12);
    let day = parse_uint(&s[8..10], 1, i64::from(days_in(month as u32, year as i32)));
    let hour = parse_uint(&s[11..13], 0, 23);
    let min = parse_uint(&s[14..16], 0, 59);
    let sec = parse_uint(&s[17..19], 0, 59);
    if !ok.get()
        || !(s[4] == b'-' && s[7] == b'-' && s[10] == b'T' && s[13] == b':' && s[16] == b':')
    {
        return None;
    }
    let mut s = &s[19..];

    let mut nsec: u32 = 0;
    if s.len() >= 2 && s[0] == b'.' && s[1].is_ascii_digit() {
        let mut n = 2;
        while n < s.len() && s[n].is_ascii_digit() {
            n += 1;
        }
        let digits = &s[1..n.min(10)];
        let mut ns: u32 = 0;
        for &c in digits {
            ns = ns * 10 + u32::from(c - b'0');
        }
        for _ in digits.len()..9 {
            ns *= 10;
        }
        nsec = ns;
        s = &s[n..];
    }

    let dt = Date::new(year as i16, month as i8, day as i8).ok()?.at(
        hour as i8,
        min as i8,
        sec as i8,
        nsec as i32,
    );
    let mut offset_secs = 0i32;
    if !(s.len() == 1 && s[0] == b'Z') {
        if s.len() != "-07:00".len() {
            return None;
        }
        let hr = parse_uint(&s[1..3], 0, 23);
        let mm = parse_uint(&s[4..6], 0, 59);
        if !ok.get() || !((s[0] == b'-' || s[0] == b'+') && s[3] == b':') {
            return None;
        }
        offset_secs = ((hr * 60 + mm) * 60) as i32;
        if s[0] == b'-' {
            offset_secs = -offset_secs;
        }
    }
    let offset = Offset::from_seconds(offset_secs).ok()?;
    let ts = offset.to_timestamp(dt).ok()?;
    Some(Time { ts, offset })
}

impl From<Timestamp> for Time {
    fn from(ts: Timestamp) -> Self {
        Self::from_utc(ts)
    }
}

impl From<Time> for Timestamp {
    fn from(t: Time) -> Self {
        t.ts
    }
}

impl Add<SignedDuration> for Time {
    type Output = Self;
    fn add(self, d: SignedDuration) -> Self {
        Self {
            ts: self.ts.checked_add(d).unwrap_or(self.ts),
            offset: self.offset,
        }
    }
}

impl Sub<SignedDuration> for Time {
    type Output = Self;
    fn sub(self, d: SignedDuration) -> Self {
        Self {
            ts: self.ts.checked_sub(d).unwrap_or(self.ts),
            offset: self.offset,
        }
    }
}

impl Add<Duration> for Time {
    type Output = Self;
    fn add(self, d: Duration) -> Self {
        let sd = SignedDuration::try_from(d).unwrap_or(SignedDuration::MAX);
        Self {
            ts: self.ts.checked_add(sd).unwrap_or(self.ts),
            offset: self.offset,
        }
    }
}

impl Sub<Duration> for Time {
    type Output = Self;
    fn sub(self, d: Duration) -> Self {
        let sd = SignedDuration::try_from(d).unwrap_or(SignedDuration::MAX);
        Self {
            ts: self.ts.checked_sub(sd).unwrap_or(self.ts),
            offset: self.offset,
        }
    }
}

impl Sub<Time> for Time {
    type Output = SignedDuration;
    fn sub(self, other: Time) -> SignedDuration {
        self.ts.duration_since(other.ts)
    }
}

impl fmt::Debug for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_rfc3339_nano())
    }
}

impl fmt::Display for Time {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.format_rfc3339_nano())
    }
}

impl Serialize for Time {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.format_rfc3339_nano())
    }
}

impl<'de> Deserialize<'de> for Time {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s: Option<String> = Option::deserialize(d)?;
        match s.as_deref() {
            None | Some("") => Ok(Self::zero()),
            Some(s) => Self::parse_rfc3339(s).map_err(serde::de::Error::custom),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_wire_bytes_and_millis_match_go() {
        let cases = [
            "0001-01-01T00:00:00Z",
            "2026-12-21T21:30:00Z",
            "2026-12-21T21:30:00.123456789Z",
            "2026-12-21T15:30:00-06:00",
            "2026-12-21T15:30:00.5+05:30",
        ];
        for raw in cases {
            let t = Time::parse_rfc3339(raw).expect("parse");
            assert_eq!(t.format_rfc3339_nano(), raw);
            let json = serde_json::to_string(&t).expect("serialize");
            assert_eq!(json, format!("\"{raw}\""));
            let back: Time = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(back, t);
            assert_eq!(back.format_rfc3339_nano(), raw);
        }
        assert!(Time::zero().is_zero());
        assert!(is_zero(&Time::zero()));
        assert_eq!(Time::zero().format_rfc3339(), "0001-01-01T00:00:00Z");
        assert_eq!(Time::zero().format_rfc3339_nano(), "0001-01-01T00:00:00Z");
        assert_eq!(Time::zero().format_or_empty(), "");

        let t = Time::date_utc(2026, 10, 24, 14, 0, 5, 120_000_900);
        assert_eq!(t.format_millis(), "2026-10-24T14:00:05.120Z");
        assert_eq!(
            t.truncate_seconds().format_rfc3339_nano(),
            "2026-10-24T14:00:05Z"
        );

        let a = Time::parse_rfc3339("2026-12-21T21:30:00Z").unwrap();
        let b = Time::parse_rfc3339("2026-12-21T15:30:00-06:00").unwrap();
        assert!(a.equal(&b));
        assert_eq!(b.utc().format_rfc3339_nano(), "2026-12-21T21:30:00Z");

        for bad in [
            "",
            "x",
            "2026-10-24",
            "2026-10-24 14:00:00Z",
            "2026-02-30T00:00:00Z",
            "2026-10-24T14:00:00",
            "2026-10-24T14:00:00+0600",
            "2026-10-24T24:00:00Z",
        ] {
            assert!(Time::parse_rfc3339(bad).is_err(), "{bad:?} parsed");
            assert!(Time::parse_or_zero(bad).is_zero());
        }
    }

    #[cfg(feature = "clock")]
    #[test]
    fn clock_now_is_non_zero() {
        assert!(!Time::now().is_zero());
        assert!(!Time::now_utc().is_zero());
        assert!(!Time::now_utc().local().is_zero());
    }
}
