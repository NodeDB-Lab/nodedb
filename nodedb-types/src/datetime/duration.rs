// SPDX-License-Identifier: Apache-2.0

//! Microseconds-precision signed duration type.

use serde::{Deserialize, Serialize};

use super::error::NdbDateTimeError;

/// Microseconds-precision duration (signed).
///
/// String format: human-readable `"1h30m15s"` or `"500ms"`.
///
/// `#[non_exhaustive]` — a `months` field for calendar-interval semantics
/// may be added alongside the microsecond component.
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
pub struct NdbDuration {
    /// Microseconds (signed: negative = past).
    pub micros: i64,
}

impl NdbDuration {
    pub fn from_micros(micros: i64) -> Self {
        Self { micros }
    }

    /// Create from milliseconds.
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

    /// Create from seconds.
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

    /// Create from minutes.
    ///
    /// Returns `Err` if `mins * 60_000_000` overflows `i64`.
    pub fn from_minutes(mins: i64) -> Result<Self, NdbDateTimeError> {
        let micros = mins
            .checked_mul(60_000_000)
            .ok_or(NdbDateTimeError::Overflow {
                input: mins,
                unit: "minutes",
            })?;
        Ok(Self { micros })
    }

    /// Create from hours.
    ///
    /// Returns `Err` if `hours * 3_600_000_000` overflows `i64`.
    pub fn from_hours(hours: i64) -> Result<Self, NdbDateTimeError> {
        let micros = hours
            .checked_mul(3_600_000_000)
            .ok_or(NdbDateTimeError::Overflow {
                input: hours,
                unit: "hours",
            })?;
        Ok(Self { micros })
    }

    /// Create from days.
    ///
    /// Returns `Err` if `days * 86_400_000_000` overflows `i64`.
    pub fn from_days(days: i64) -> Result<Self, NdbDateTimeError> {
        let micros = days
            .checked_mul(86_400_000_000)
            .ok_or(NdbDateTimeError::Overflow {
                input: days,
                unit: "days",
            })?;
        Ok(Self { micros })
    }

    pub fn as_secs_f64(&self) -> f64 {
        self.micros as f64 / 1_000_000.0
    }

    pub fn as_millis(&self) -> i64 {
        self.micros / 1_000
    }

    /// Format as human-readable string.
    pub fn to_human(&self) -> String {
        let abs = self.micros.unsigned_abs();
        let sign = if self.micros < 0 { "-" } else { "" };

        if abs < 1_000 {
            return format!("{sign}{abs}us");
        }
        if abs < 1_000_000 {
            return format!("{sign}{}ms", abs / 1_000);
        }

        let total_secs = abs / 1_000_000;
        let hours = total_secs / 3600;
        let mins = (total_secs % 3600) / 60;
        let secs = total_secs % 60;

        if hours > 0 {
            if mins > 0 || secs > 0 {
                format!("{sign}{hours}h{mins}m{secs}s")
            } else {
                format!("{sign}{hours}h")
            }
        } else if mins > 0 {
            if secs > 0 {
                format!("{sign}{mins}m{secs}s")
            } else {
                format!("{sign}{mins}m")
            }
        } else {
            format!("{sign}{secs}s")
        }
    }

    /// Format in PostgreSQL `IntervalStyle = postgres` (`9 days`, `1 day 02:30:00`,
    /// `00:00:01.5`, `00:00:00`).
    pub fn to_pg_interval(&self) -> String {
        const MICROS_PER_DAY: i128 = 86_400_000_000;
        let total = i128::from(self.micros);
        if total == 0 {
            return "00:00:00".to_string();
        }
        let days = total / MICROS_PER_DAY;
        let rem = total % MICROS_PER_DAY;
        let day_part = if days == 0 {
            None
        } else if days == 1 {
            Some("1 day".to_string())
        } else {
            Some(format!("{days} days"))
        };
        let time_part = if rem == 0 {
            None
        } else {
            let sign = if rem < 0 { "-" } else { "" };
            let abs_rem = rem.unsigned_abs();
            let total_secs = abs_rem / 1_000_000;
            let frac_us = abs_rem % 1_000_000;
            let hours = total_secs / 3600;
            let mins = (total_secs % 3600) / 60;
            let secs = total_secs % 60;
            if frac_us == 0 {
                Some(format!("{sign}{hours:02}:{mins:02}:{secs:02}"))
            } else {
                let frac = format!("{frac_us:06}");
                let trimmed = frac.trim_end_matches('0');
                Some(format!("{sign}{hours:02}:{mins:02}:{secs:02}.{trimmed}"))
            }
        };
        match (day_part, time_part) {
            (Some(d), Some(t)) => format!("{d} {t}"),
            (Some(d), None) => d,
            (None, Some(t)) => t,
            (None, None) => "00:00:00".to_string(),
        }
    }

    /// Parse from human-readable string: "1h30m", "500ms", "30s", "2d".
    ///
    /// Returns `None` if the string is malformed or any multiplication overflows.
    pub fn parse(s: &str) -> Option<Self> {
        let s = s.trim();
        if s.is_empty() {
            return None;
        }

        if let Some(parsed) = parse_clock(s) {
            return Some(parsed);
        }

        let (neg, s) = if let Some(rest) = s.strip_prefix('-') {
            (true, rest)
        } else {
            (false, s)
        };

        if let Some(parsed) = parse_sql_words(s, neg) {
            return Some(parsed);
        }

        // Simple suffix parsing.
        if let Some(n) = s.strip_suffix("us") {
            return Some(Self::from_micros(parse_signed_digits(n, neg)?));
        }
        if let Some(n) = s.strip_suffix("ms") {
            let v = parse_signed_digits(n, neg)?;
            return Self::from_millis(v).ok();
        }
        if let Some(n) = s.strip_suffix('d') {
            let v = parse_signed_digits(n, neg)?;
            return Self::from_days(v).ok();
        }

        // Compound: "1h30m15s"
        let mut total_micros: i64 = 0;
        let mut num_buf = String::new();
        for c in s.chars() {
            if c.is_ascii_digit() {
                num_buf.push(c);
            } else {
                let n: i64 = num_buf.parse().ok()?;
                num_buf.clear();
                let part = match c {
                    'h' => n.checked_mul(3_600_000_000)?,
                    'm' => n.checked_mul(60_000_000)?,
                    's' => n.checked_mul(1_000_000)?,
                    _ => return None,
                };
                total_micros = total_micros.checked_add(part)?;
            }
        }
        // Trailing number without suffix = seconds.
        if !num_buf.is_empty() {
            let n: i64 = num_buf.parse().ok()?;
            let part = n.checked_mul(1_000_000)?;
            total_micros = total_micros.checked_add(part)?;
        }

        if total_micros == 0 {
            return None;
        }

        let signed_micros = if neg {
            total_micros.checked_neg()?
        } else {
            total_micros
        };
        Some(Self::from_micros(signed_micros))
    }
}

/// Parse the form [`NdbDuration::to_pg_interval`] prints: `[±]N day[s]`, then
/// `[±]HH:MM:SS[.ffffff]`. The day part can be absent, the clock part not.
fn parse_clock(s: &str) -> Option<NdbDuration> {
    let (days, clock) = match s.rsplit_once(char::is_whitespace) {
        None => (0, s),
        Some((days, clock)) => {
            let (count, unit) = days.trim_end().split_once(char::is_whitespace)?;
            let unit = unit.trim();
            if !(unit.eq_ignore_ascii_case("day") || unit.eq_ignore_ascii_case("days")) {
                return None;
            }
            (count.parse::<i64>().ok()?, clock)
        }
    };
    let (sign, clock) = if let Some(rest) = clock.strip_prefix('-') {
        (-1, rest)
    } else if let Some(rest) = clock.strip_prefix('+') {
        (1, rest)
    } else {
        (1, clock)
    };
    let mut parts = clock.split(':');
    let (hours, minutes, seconds) = (parts.next()?, parts.next()?, parts.next()?);
    let (seconds, fraction) = seconds.split_once('.').unwrap_or((seconds, "0"));
    let digits = |text: &str| text.bytes().all(|b| b.is_ascii_digit());
    if parts.next().is_some()
        || fraction.is_empty()
        || fraction.len() > 6
        || ![hours, minutes, seconds, fraction].into_iter().all(digits)
    {
        return None;
    }
    let (hours, minutes, seconds): (i64, i64, i64) = (
        hours.parse().ok()?,
        minutes.parse().ok()?,
        seconds.parse().ok()?,
    );
    if minutes > 59 || seconds > 59 {
        return None;
    }
    let micros = fraction.parse::<i64>().ok()? * 10_i64.pow(6 - fraction.len() as u32);
    let clock = hours
        .checked_mul(3_600)?
        .checked_add(minutes * 60 + seconds)?
        .checked_mul(1_000_000)?
        .checked_add(micros)?;
    days.checked_mul(86_400_000_000)?
        .checked_add(sign * clock)
        .map(NdbDuration::from_micros)
}

/// Parse SQL-style word-pair intervals such as `"1 hour"`, `"30 minutes"`,
/// `"2 days 4 hours"`, `"500 ms"`. Returns `None` if `s` has fewer than two
/// whitespace-separated tokens or any token pair is invalid.
fn parse_sql_words(s: &str, outer_neg: bool) -> Option<NdbDuration> {
    let tokens: Vec<&str> = s.split_whitespace().collect();
    if tokens.len() < 2 || !tokens.len().is_multiple_of(2) {
        return None;
    }
    let mut total_micros: i64 = 0;
    for pair in tokens.as_chunks::<2>().0 {
        let n: i64 = pair[0].parse().ok()?;
        let unit_micros: i64 = match pair[1].to_ascii_lowercase().as_str() {
            "us" | "usec" | "usecs" | "microsecond" | "microseconds" => 1,
            "ms" | "msec" | "msecs" | "millisecond" | "milliseconds" => 1_000,
            "s" | "sec" | "secs" | "second" | "seconds" => 1_000_000,
            "m" | "min" | "mins" | "minute" | "minutes" => 60_000_000,
            "h" | "hr" | "hrs" | "hour" | "hours" => 3_600_000_000,
            "d" | "day" | "days" => 86_400_000_000,
            "w" | "week" | "weeks" => 7 * 86_400_000_000,
            _ => return None,
        };
        let part = n.checked_mul(unit_micros)?;
        total_micros = total_micros.checked_add(part)?;
    }
    let signed = if outer_neg {
        total_micros.checked_neg()?
    } else {
        total_micros
    };
    Some(NdbDuration::from_micros(signed))
}

/// Parse an unsigned ASCII digit sequence and apply an optional outer negation.
fn parse_signed_digits(raw: &str, neg: bool) -> Option<i64> {
    let digits = raw.trim_end();
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mag: u64 = digits.parse().ok()?;
    if neg {
        if mag == (i64::MAX as u64) + 1 {
            Some(i64::MIN)
        } else {
            i64::try_from(mag).ok()?.checked_neg()
        }
    } else {
        i64::try_from(mag).ok()
    }
}

impl std::fmt::Display for NdbDuration {
    /// The PostgreSQL interval text. It is exact, so two durations share a
    /// text only when they are equal: a key and an index entry rely on it.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_pg_interval())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_postgres_text_reads_back() {
        for micros in [
            0,
            1,
            1_500_000,
            5_400_000_000,
            86_400_000_000,
            95_400_000_000,
            777_600_000_000,
            -1,
            -5_400_000_000,
            -95_400_000_000,
            -777_600_000_000,
        ] {
            let duration = NdbDuration::from_micros(micros);
            let text = duration.to_pg_interval();
            assert_eq!(NdbDuration::parse(&text), Some(duration), "{text}");
        }
        for text in [
            "1:2",
            "00:60:00",
            "x day 00:00:01",
            "00:00:01.1234567",
            "1 h 00:00:01",
        ] {
            assert_eq!(NdbDuration::parse(text), None, "{text}");
        }
    }

    #[test]
    fn duration_human_format() {
        assert_eq!(
            NdbDuration::from_secs(90).expect("90s in range").to_human(),
            "1m30s"
        );
        assert_eq!(
            NdbDuration::from_hours(2).expect("2h in range").to_human(),
            "2h"
        );
        assert_eq!(
            NdbDuration::from_millis(500)
                .expect("500ms in range")
                .to_human(),
            "500ms"
        );
        assert_eq!(NdbDuration::from_micros(42).to_human(), "42us");
        assert_eq!(
            NdbDuration::from_secs(3661)
                .expect("3661s in range")
                .to_human(),
            "1h1m1s"
        );
    }

    #[test]
    fn duration_parse() {
        assert_eq!(NdbDuration::parse("30s").unwrap().micros, 30_000_000);
        assert_eq!(NdbDuration::parse("1h30m").unwrap().micros, 5_400_000_000);
        assert_eq!(NdbDuration::parse("500ms").unwrap().micros, 500_000);
        assert_eq!(NdbDuration::parse("2d").unwrap().micros, 172_800_000_000);
        assert_eq!(NdbDuration::parse("-5s").unwrap().micros, -5_000_000);
    }

    #[test]
    fn duration_roundtrip() {
        let d = NdbDuration::from_secs(3661).expect("3661s in range");
        let s = d.to_human();
        let parsed = NdbDuration::parse(&s).unwrap();
        assert_eq!(d.micros, parsed.micros);
    }

    #[test]
    fn duration_from_millis_overflow() {
        assert!(NdbDuration::from_millis(i64::MAX).is_err());
    }

    #[test]
    fn duration_from_secs_overflow() {
        assert!(NdbDuration::from_secs(i64::MAX).is_err());
    }

    #[test]
    fn duration_from_minutes_overflow() {
        assert!(NdbDuration::from_minutes(i64::MAX).is_err());
    }

    #[test]
    fn duration_from_hours_overflow() {
        assert!(NdbDuration::from_hours(i64::MAX).is_err());
    }

    #[test]
    fn duration_from_days_overflow() {
        assert!(NdbDuration::from_days(i64::MAX).is_err());
    }

    #[test]
    fn duration_parse_overflow() {
        // Enough hours to overflow: i64::MAX / 3_600_000_000 ≈ 2_562_047_788
        let overflow_str = "9999999999999999h";
        assert!(NdbDuration::parse(overflow_str).is_none());
    }

    #[test]
    fn duration_parse_rejects_double_sign_and_leading_plus() {
        let invalid = [
            "--9223372036854775808us",
            "--9223372036854775808ms",
            "--9223372036854775808d",
            "--5us",
            "--5ms",
            "--5d",
            "-+5us",
            "+5us",
            "- 5us",
            "-us",
        ];
        for s in invalid {
            assert!(NdbDuration::parse(s).is_none(), "expected None for {s:?}");
        }
    }

    #[test]
    fn duration_parse_single_neg_i64_min_us() {
        assert_eq!(
            NdbDuration::parse("-9223372036854775808us"),
            Some(NdbDuration::from_micros(i64::MIN))
        );
        assert!(NdbDuration::parse("-9223372036854775808ms").is_none());
        assert!(NdbDuration::parse("-9223372036854775808d").is_none());
    }

    #[test]
    fn duration_pg_interval_format() {
        assert_eq!(NdbDuration::from_micros(0).to_pg_interval(), "00:00:00");
        assert_eq!(
            NdbDuration::from_days(9).unwrap().to_pg_interval(),
            "9 days"
        );
        assert_eq!(NdbDuration::from_days(1).unwrap().to_pg_interval(), "1 day");
        assert_eq!(
            NdbDuration::from_days(-1).unwrap().to_pg_interval(),
            "-1 days"
        );
        assert_eq!(
            NdbDuration::from_hours(2).unwrap().to_pg_interval(),
            "02:00:00"
        );
        assert_eq!(
            NdbDuration::from_micros(1_500_000).to_pg_interval(),
            "00:00:01.5"
        );
        assert_eq!(
            NdbDuration::from_secs(86_400 + 9_000)
                .unwrap()
                .to_pg_interval(),
            "1 day 02:30:00"
        );
        assert_eq!(
            NdbDuration::from_secs(-(86_400 + 9_000))
                .unwrap()
                .to_pg_interval(),
            "-1 days -02:30:00"
        );
    }

    #[test]
    fn duration_parse_pg_clock_accepts_plus_and_case_insensitive_day() {
        assert_eq!(
            NdbDuration::parse("+01:00:00"),
            Some(NdbDuration::from_micros(3_600_000_000))
        );
        assert_eq!(
            NdbDuration::parse("1 DAY 01:00:00"),
            Some(NdbDuration::from_micros(90_000_000_000))
        );
        assert_eq!(
            NdbDuration::parse("+2 DAYS +00:30:00.5"),
            Some(NdbDuration::from_micros(2 * 86_400_000_000 + 1_800_500_000))
        );
        assert_eq!(
            NdbDuration::parse("-1 DAYS -01:00:00"),
            Some(NdbDuration::from_micros(-90_000_000_000))
        );
        for bad in ["++01:00:00", "+-01:00:00", "1 DAY 01:60:00"] {
            assert!(
                NdbDuration::parse(bad).is_none(),
                "expected None for {bad:?}"
            );
        }
    }

    /// `Display` is a key text: it keeps every microsecond and parses back.
    #[test]
    fn display_is_exact_and_parses_back() {
        for micros in [
            0,
            1,
            1_500,
            1_000_000,
            1_500_000,
            5_400_000_000,
            86_400_000_000,
            95_400_000_001,
            -1_500_000,
            -95_400_000_000,
        ] {
            let text = NdbDuration::from_micros(micros).to_string();
            assert_eq!(
                NdbDuration::parse(&text).map(|d| d.micros),
                Some(micros),
                "{text}"
            );
        }
    }
}
