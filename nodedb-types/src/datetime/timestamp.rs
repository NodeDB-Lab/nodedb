// SPDX-License-Identifier: Apache-2.0

//! Microseconds-precision UTC timestamp type.

use serde::{Deserialize, Serialize};

use super::duration::NdbDuration;
use super::error::NdbDateTimeError;

/// Microseconds-precision UTC timestamp.
///
/// Stores microseconds since Unix epoch as i64. Supports dates from
/// ~292,000 years BCE to ~292,000 years CE.
///
/// String format: ISO 8601 `"2024-03-15T10:30:00.000000Z"`.
///
/// `#[non_exhaustive]` — a timezone offset field may be added when
/// named-timezone support is introduced.
#[non_exhaustive]
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct NdbDateTime {
    /// Microseconds since Unix epoch (1970-01-01T00:00:00Z).
    pub micros: i64,
}

impl NdbDateTime {
    /// Create from microseconds since epoch.
    pub fn from_micros(micros: i64) -> Self {
        Self { micros }
    }

    /// Create from milliseconds since epoch.
    ///
    /// Returns `Err` if `millis * 1_000` overflows `i64`.
    pub fn from_millis(millis: i64) -> Result<Self, NdbDateTimeError> {
        let micros = millis
            .checked_mul(1_000)
            .ok_or(NdbDateTimeError::Overflow {
                input: millis,
                unit: "millis",
            })?;
        Ok(Self { micros })
    }

    /// Create from seconds since epoch.
    ///
    /// Returns `Err` if `secs * 1_000_000` overflows `i64`.
    pub fn from_secs(secs: i64) -> Result<Self, NdbDateTimeError> {
        let micros = secs
            .checked_mul(1_000_000)
            .ok_or(NdbDateTimeError::Overflow {
                input: secs,
                unit: "secs",
            })?;
        Ok(Self { micros })
    }

    /// Current UTC time.
    ///
    /// Converts `SystemTime` microseconds (`u128`) to `i64`. Saturates at
    /// `i64::MAX` (year ~292,277 CE) rather than wrapping — clocks that far
    /// in the future simply report the maximum representable timestamp.
    pub fn now() -> Self {
        let dur = web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_else(|_| {
                use std::sync::atomic::{AtomicBool, Ordering};
                static LOGGED: AtomicBool = AtomicBool::new(false);
                if !LOGGED.swap(true, Ordering::Relaxed) {
                    tracing::error!(
                        module = module_path!(),
                        "system clock is before UNIX_EPOCH; using 0 (epoch) \
                         — check NTP/RTC configuration"
                    );
                }
                std::time::Duration::ZERO
            });
        Self {
            micros: i64::try_from(dur.as_micros()).unwrap_or(i64::MAX),
        }
    }

    /// Extract year, month, day, hour, minute, second components.
    pub fn components(&self) -> DateTimeComponents {
        let total_secs = self.micros.div_euclid(1_000_000);
        let micros_rem = self.micros.rem_euclid(1_000_000) as u32;

        // Civil date from Unix timestamp (algorithm from Howard Hinnant).
        let mut days = total_secs.div_euclid(86400) as i32;
        let day_secs = total_secs.rem_euclid(86400) as u32;

        days += 719_468; // shift epoch from 1970-01-01 to 0000-03-01
        let era = if days >= 0 { days } else { days - 146_096 } / 146_097;
        let doe = (days - era * 146_097) as u32;
        let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
        let y = yoe as i32 + era * 400;
        let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
        let mp = (5 * doy + 2) / 153;
        let d = doy - (153 * mp + 2) / 5 + 1;
        let m = if mp < 10 { mp + 3 } else { mp - 9 };
        let year = if m <= 2 { y + 1 } else { y };

        DateTimeComponents {
            year,
            month: m as u8,
            day: d as u8,
            hour: (day_secs / 3600) as u8,
            minute: ((day_secs % 3600) / 60) as u8,
            second: (day_secs % 60) as u8,
            microsecond: micros_rem,
        }
    }

    /// Format as ISO 8601 string: `"2024-03-15T10:30:00.000000Z"`.
    pub fn to_iso8601(&self) -> String {
        let c = self.components();
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
            c.year, c.month, c.day, c.hour, c.minute, c.second, c.microsecond
        )
    }

    /// Format as PostgreSQL `timestamp without time zone` text:
    /// `"2024-03-15 10:30:00"`, or `"2024-03-15 10:30:00.123456"` with
    /// trailing fractional zeros trimmed.
    pub fn to_pg_timestamp(&self) -> String {
        let c = self.components();
        let mut out = format!(
            "{:04}-{:02}-{:02} {:02}:{:02}:{:02}",
            c.year, c.month, c.day, c.hour, c.minute, c.second
        );
        if c.microsecond != 0 {
            let mut frac = c.microsecond;
            let mut width = 6usize;
            while frac.is_multiple_of(10) {
                frac /= 10;
                width -= 1;
            }
            use std::fmt::Write as _;
            let _ = write!(out, ".{frac:0width$}");
        }
        out
    }

    /// Format as PostgreSQL `timestamp with time zone` text in UTC:
    /// `"2024-03-15 10:30:00+00"`, or `"2024-03-15 10:30:00.123456+00"`.
    pub fn to_pg_timestamptz(&self) -> String {
        let mut out = self.to_pg_timestamp();
        out.push_str("+00");
        out
    }

    /// Parse from ISO 8601 text.
    ///
    /// Accepts `"2024-03-15T10:30:00Z"`, `"2024-03-15 10:30:00"`,
    /// `"2024-03-15T10:30:00.123456Z"`, `"2024-03-15"` (midnight UTC), and
    /// a trailing UTC offset in place of `Z` — `+05:30`, `-0800`, `+02` —
    /// which shifts the result to UTC. Seconds are optional. Every component
    /// must parse whole: trailing characters after the seconds, the fraction
    /// or the offset are refused rather than dropped, so an unrecognised
    /// spelling is `None`, never a silently different instant.
    pub fn parse(s: &str) -> Option<Self> {
        let (body, offset_secs) = split_utc_offset(s.trim())?;

        if body.len() == 10 {
            // Date only: "2024-03-15" → midnight UTC.
            let (year, month, day) = parse_civil_date(body)?;
            return Self::from_civil(year, month, day, 0, 0, 0, 0)?.shift_secs(-offset_secs);
        }

        // Full: "2024-03-15T10:30:00" or "2024-03-15T10:30:00.123456"
        let (date_part, time_part) = body.split_once('T').or_else(|| body.split_once(' '))?;
        let (year, month, day) = parse_civil_date(date_part)?;

        let (time_main, frac) = match time_part.split_once('.') {
            Some((t, f)) => (t, Some(f)),
            None => (time_part, None),
        };
        let mut time_parts = time_main.split(':');
        let (Some(hour_str), Some(minute_str), second_opt, None) = (
            time_parts.next(),
            time_parts.next(),
            time_parts.next(),
            time_parts.next(),
        ) else {
            return None;
        };
        let is_digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
        if !is_digits(hour_str)
            || !is_digits(minute_str)
            || second_opt.is_some_and(|part| !is_digits(part))
        {
            return None;
        }
        let hour: u32 = hour_str.parse().ok()?;
        let minute: u32 = minute_str.parse().ok()?;
        let second: u32 = match second_opt {
            Some(text) => text.parse().ok()?,
            None => 0,
        };
        if hour > 23 || minute > 59 || second > 59 {
            return None;
        }

        // Fractional seconds: one to nine digits, read to microseconds.
        let micros: u32 = match frac {
            Some(digits) => {
                if digits.is_empty()
                    || digits.len() > 9
                    || !digits.bytes().all(|b| b.is_ascii_digit())
                {
                    return None;
                }
                let padded = format!("{digits:0<6}");
                padded[..6].parse().ok()?
            }
            None => 0,
        };

        Self::from_civil(year, month, day, hour, minute, second, micros)?.shift_secs(-offset_secs)
    }

    /// Shift by whole seconds, or `None` on overflow.
    fn shift_secs(self, secs: i64) -> Option<Self> {
        let micros = self.micros.checked_add(secs.checked_mul(1_000_000)?)?;
        Some(Self { micros })
    }

    /// Build from civil date components.
    ///
    /// Returns `None` if any intermediate multiplication overflows `i64`.
    fn from_civil(
        year: i32,
        month: u32,
        day: u32,
        hour: u32,
        minute: u32,
        second: u32,
        micros: u32,
    ) -> Option<Self> {
        if !is_valid_civil(year, month, day, hour, minute, second) || micros > 999_999 {
            return None;
        }
        // Inverse of the Hinnant algorithm.
        let y = if month <= 2 {
            year.checked_sub(1)?
        } else {
            year
        };
        let m = if month <= 2 { month + 9 } else { month - 3 };
        let era = if y >= 0 { y } else { y.checked_sub(399)? } / 400;
        let yoe = (y - era * 400) as u32;
        let doy = (153 * m + 2) / 5 + day - 1;
        let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        let days = (era as i64)
            .checked_mul(146_097)?
            .checked_add(doe as i64)?
            .checked_sub(719_468)?;
        let total_secs = days
            .checked_mul(86400)?
            .checked_add(hour as i64 * 3600)?
            .checked_add(minute as i64 * 60)?
            .checked_add(second as i64)?;
        let result_micros = total_secs
            .checked_mul(1_000_000)?
            .checked_add(micros as i64)?;
        Some(Self {
            micros: result_micros,
        })
    }

    /// Add a duration.
    ///
    /// Returns `Err` if the result overflows `i64`.
    pub fn add_duration(&self, d: NdbDuration) -> Result<Self, NdbDateTimeError> {
        let micros = self
            .micros
            .checked_add(d.micros)
            .ok_or(NdbDateTimeError::AddOverflow)?;
        Ok(Self { micros })
    }

    /// Subtract a duration.
    ///
    /// Returns `Err` if the result overflows `i64`.
    pub fn sub_duration(&self, d: NdbDuration) -> Result<Self, NdbDateTimeError> {
        let micros = self
            .micros
            .checked_sub(d.micros)
            .ok_or(NdbDateTimeError::SubOverflow)?;
        Ok(Self { micros })
    }

    /// Duration between two timestamps (self - other).
    ///
    /// Returns `Err` if the result overflows `i64`.
    pub fn duration_since(&self, other: &NdbDateTime) -> Result<NdbDuration, NdbDateTimeError> {
        let micros = self
            .micros
            .checked_sub(other.micros)
            .ok_or(NdbDateTimeError::SubOverflow)?;
        Ok(NdbDuration { micros })
    }

    /// Unix epoch seconds.
    pub fn unix_secs(&self) -> i64 {
        self.micros.div_euclid(1_000_000)
    }

    /// Unix epoch milliseconds.
    pub fn unix_millis(&self) -> i64 {
        self.micros.div_euclid(1_000)
    }
}

/// Split a trailing `Z` or `±HH[:MM]` / `±HHMM` UTC offset off `s`, returning
/// the remaining text and the offset in seconds east of UTC (`0` when there
/// is none). A `-` inside the date part is never read as an offset: only a
/// sign after the last `T` / ` ` time separator counts.
fn split_utc_offset(s: &str) -> Option<(&str, i64)> {
    if let Some(body) = s.strip_suffix('Z').or_else(|| s.strip_suffix('z')) {
        return Some((body, 0));
    }
    // The offset can only follow the time part, or a bare `YYYY-MM-DD`.
    let time_start = match s.rfind(['T', ' ']) {
        Some(i) => i + 1,
        None => {
            let at = s.len().min(10);
            if !s.is_char_boundary(at) {
                return None;
            }
            at
        }
    };
    let Some(sign_at) = s[time_start..].rfind(['+', '-']).map(|i| time_start + i) else {
        return Some((s, 0));
    };
    let sign: i64 = if s.as_bytes()[sign_at] == b'-' { -1 } else { 1 };
    let rest = &s[sign_at + 1..];
    let (hh, mm) = match (rest.len(), rest.as_bytes().get(2)) {
        (2, None) => (rest, "0"),
        (4, Some(b)) if b.is_ascii_digit() => (&rest[..2], &rest[2..]),
        (5, Some(&b':')) => (&rest[..2], &rest[3..]),
        _ => return None,
    };
    if !hh.bytes().all(|b| b.is_ascii_digit()) || !mm.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let hours: i64 = hh.parse().ok()?;
    let minutes: i64 = mm.parse().ok()?;
    if hours > 23 || minutes > 59 {
        return None;
    }
    Some((&s[..sign_at], sign * (hours * 3600 + minutes * 60)))
}

const fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

const fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

fn is_valid_civil(year: i32, month: u32, day: u32, hour: u32, minute: u32, second: u32) -> bool {
    (1..=12).contains(&month)
        && (1..=days_in_month(year, month)).contains(&day)
        && hour <= 23
        && minute <= 59
        && second <= 59
}

/// Failure classifying a strict civil-date parse (`YYYY-MM-DD`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DateParseError {
    /// Text does not match `YYYY-MM-DD` (SQLSTATE `22007`).
    InvalidFormat,
    /// Syntax is `YYYY-MM-DD`, but month, day, or year is out of calendar range
    /// (SQLSTATE `22008`).
    FieldOverflow,
}

impl NdbDateTime {
    /// Validate a SQL `DATE` literal (`YYYY-MM-DD`, or a date-time whose date
    /// part is extracted), distinguishing syntax errors (`22007`) from
    /// out-of-range calendar fields such as `2024-02-30` (`22008`).
    ///
    /// `YYYY/MM/DD` and `YYYYMMDD` spell the same date, as in PostgreSQL.
    pub fn parse_date_strict(s: &str) -> Result<(i32, u32, u32), DateParseError> {
        let dashed = dashed_date(s.trim());
        let trimmed = dashed.as_ref();
        let date_part = match trimmed.split_once('T').or_else(|| trimmed.split_once(' ')) {
            Some((date, _)) => {
                let parsed = parse_civil_date_strict(date)?;
                // Verify the time/offset tail parses too.
                if Self::parse(trimmed).is_none() {
                    return Err(DateParseError::InvalidFormat);
                }
                return Ok(parsed);
            }
            None => trimmed,
        };
        let (year, month, day) = parse_civil_date_strict(date_part)?;
        if Self::from_civil(year, month, day, 0, 0, 0, 0).is_none() {
            return Err(DateParseError::FieldOverflow);
        }
        Ok((year, month, day))
    }
}

/// `text` with its leading `YYYY/MM/DD` or `YYYYMMDD` date written as
/// `YYYY-MM-DD`. Any other text is unchanged.
fn dashed_date(text: &str) -> std::borrow::Cow<'_, str> {
    let end = text.find(['T', ' ']).unwrap_or(text.len());
    let (date, rest) = text.split_at(end);
    if date.contains('/') && !date.contains('-') {
        return format!("{}{rest}", date.replace('/', "-")).into();
    }
    if date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit()) {
        return format!("{}-{}-{}{rest}", &date[..4], &date[4..6], &date[6..]).into();
    }
    text.into()
}

/// Parse `YYYY-MM-DD` strictly, separating format errors from calendar-range
/// overflows.
fn parse_civil_date_strict(s: &str) -> Result<(i32, u32, u32), DateParseError> {
    let mut parts = s.split('-');
    let (Some(year_str), Some(month_str), Some(day_str), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return Err(DateParseError::InvalidFormat);
    };
    let is_digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    if !is_digits(year_str) || !is_digits(month_str) || !is_digits(day_str) {
        return Err(DateParseError::InvalidFormat);
    }
    let year: i32 = year_str
        .parse()
        .map_err(|_| DateParseError::FieldOverflow)?;
    let month: u32 = month_str
        .parse()
        .map_err(|_| DateParseError::FieldOverflow)?;
    let day: u32 = day_str.parse().map_err(|_| DateParseError::FieldOverflow)?;
    if !(1..=12).contains(&month) || !(1..=days_in_month(year, month)).contains(&day) {
        return Err(DateParseError::FieldOverflow);
    }
    Ok((year, month, day))
}

/// Parse `YYYY-MM-DD` into its three validated components.
fn parse_civil_date(s: &str) -> Option<(i32, u32, u32)> {
    parse_civil_date_strict(s).ok()
}

impl std::fmt::Display for NdbDateTime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_iso8601())
    }
}

/// Components of a civil date-time.
#[derive(Debug, Clone, Copy)]
pub struct DateTimeComponents {
    pub year: i32,
    pub month: u8,
    pub day: u8,
    pub hour: u8,
    pub minute: u8,
    pub second: u8,
    pub microsecond: u32,
}

#[cfg(test)]
#[path = "timestamp_tests.rs"]
mod tests;
