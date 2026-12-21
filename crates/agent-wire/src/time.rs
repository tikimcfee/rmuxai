//! Go's `time.Time` on the wire: RFC 3339 with nanoseconds, zero value
//! `0001-01-01T00:00:00Z`.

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

impl Time {
    /// Go's zero time, `0001-01-01T00:00:00Z`.
    pub fn zero() -> Self {
        Self {
            ts: zero_timestamp(),
            offset: Offset::UTC,
        }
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

    /// Construct from another `Time`'s instant and offset (helper when bridging
    /// `agent_store::Time` / `agent_wire::Time`).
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

    /// `t.Format(time.RFC3339)` — whole seconds, in the time's own offset.
    pub fn format_rfc3339(&self) -> String {
        use std::fmt::Write;
        let dt = self.offset.to_datetime(self.ts);
        let mut s = String::with_capacity(25);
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
        push_offset(&mut s, self.offset.seconds());
        s
    }

    /// `t.Format(time.RFC3339Nano)`.
    pub fn format_rfc3339_nano(&self) -> String {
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
        let nanos = dt.subsec_nanosecond().unsigned_abs() % 1_000_000_000;
        if nanos != 0 {
            let mut digits = format!("{nanos:09}");
            while digits.ends_with('0') {
                digits.pop();
            }
            s.push('.');
            s.push_str(&digits);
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

    /// `time.Parse(time.RFC3339, s)` (accepting fractional seconds).
    pub fn parse_rfc3339(s: &str) -> Result<Self, String> {
        parse_rfc3339_bytes(s.as_bytes()).ok_or_else(|| {
            format!("parsing time {s:?} as \"2006-01-02T15:04:05Z07:00\": cannot parse")
        })
    }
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
    fn rfc3339_wire_bytes_match_recorded_go_values() {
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
        assert_eq!(Time::zero().format_rfc3339_nano(), "0001-01-01T00:00:00Z");
        assert_eq!(Time::zero().format_or_empty(), "");
        let a = Time::parse_rfc3339("2026-12-21T21:30:00Z").unwrap();
        let b = Time::parse_rfc3339("2026-12-21T15:30:00-06:00").unwrap();
        assert_eq!(a, b);
        assert_eq!(b.utc().format_rfc3339_nano(), "2026-12-21T21:30:00Z");
    }
}
