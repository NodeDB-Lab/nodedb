// SPDX-License-Identifier: BUSL-1.1

//! Minimal cron expression parser — Vixie POSIX 5-field dialect.
//!
//! # Dialect
//!
//! Parses the classic 5-field cron expression used by Vixie cron and POSIX:
//!
//! ```text
//! minute  hour  day-of-month  month  day-of-week
//! 0-59    0-23  1-31          1-12   0-6
//! ```
//!
//! Day-of-week uses 0 = Sunday, 1 = Monday, …, 6 = Saturday.
//!
//! # Field syntax
//!
//! - `*`       — all values in the field's range
//! - `5`       — specific value
//! - `1-5`     — inclusive range
//! - `*/15`    — step over the full range (every 15)
//! - `1-10/2`  — step over a sub-range
//! - `1,3,5`   — comma-separated list (each element may be a range or step)
//!
//! # What is NOT supported
//!
//! - **Quartz 6- or 7-field** extensions (seconds field, year field)
//! - **`@reboot`**, **`@yearly`**, **`@monthly`**, or any `@` aliases
//! - **`L`** (last day of month/week), **`W`** (nearest weekday), **`#`** (nth weekday)
//! - **`?`** wildcard (Quartz day-of-month/day-of-week wildcard)
//! - **`7`** as Sunday in the day-of-week field (use `0`)
//!
//! # UTC epoch arithmetic
//!
//! All internal epoch decomposition is UTC. There is no implicit local-time
//! adjustment. To evaluate a cron expression against a local clock, compute
//! the UTC offset yourself and call [`CronExpr::matches_epoch_with_offset`]
//! or [`CronExpr::next_fire_after_with_offset`] with the signed offset in
//! seconds.

use std::collections::BTreeSet;

/// A parsed cron expression.
#[derive(Debug, Clone)]
pub struct CronExpr {
    pub minutes: BTreeSet<u8>,       // 0-59
    pub hours: BTreeSet<u8>,         // 0-23
    pub days_of_month: BTreeSet<u8>, // 1-31
    pub months: BTreeSet<u8>,        // 1-12
    pub days_of_week: BTreeSet<u8>,  // 0-6 (0 = Sunday)
}

impl CronExpr {
    /// Parse a 5-field cron expression.
    pub fn parse(expr: &str) -> crate::Result<Self> {
        let fields: Vec<&str> = expr.split_whitespace().collect();
        if fields.len() != 5 {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "expected 5 fields (minute hour dom month dow), got {}",
                    fields.len()
                ),
            });
        }

        Ok(Self {
            minutes: parse_field(fields[0], 0, 59)?,
            hours: parse_field(fields[1], 0, 23)?,
            days_of_month: parse_field(fields[2], 1, 31)?,
            months: parse_field(fields[3], 1, 12)?,
            days_of_week: parse_field(fields[4], 0, 6)?,
        })
    }

    /// Check if the given wall-clock time matches this cron expression.
    pub fn matches(&self, minute: u8, hour: u8, day: u8, month: u8, weekday: u8) -> bool {
        self.minutes.contains(&minute)
            && self.hours.contains(&hour)
            && self.days_of_month.contains(&day)
            && self.months.contains(&month)
            && self.days_of_week.contains(&weekday)
    }

    /// Check if the cron fires at the given Unix epoch seconds.
    pub fn matches_epoch(&self, epoch_secs: u64) -> bool {
        let (minute, hour, day, month, weekday) = epoch_to_fields(epoch_secs);
        self.matches(minute, hour, day, month, weekday)
    }

    /// Find the next fire time after `after_epoch_secs`.
    ///
    /// Scans forward minute-by-minute up to 366 days. Returns `None` if no
    /// match found (should only happen for impossible cron expressions).
    pub fn next_fire_after(&self, after_epoch_secs: u64) -> Option<u64> {
        // Start at the next minute boundary.
        let start = (after_epoch_secs / 60 + 1) * 60;
        // Scan up to 366 days (527040 minutes).
        let max_minutes = 366 * 24 * 60;
        for i in 0..max_minutes {
            let candidate = start + i * 60;
            if self.matches_epoch(candidate) {
                return Some(candidate);
            }
        }
        None
    }

    /// Check if the cron fires at the given Unix epoch seconds, after applying
    /// a fixed UTC offset.
    ///
    /// The offset is added to `epoch_secs` before decomposing into wall-clock
    /// fields, effectively converting UTC time to the local time expressed by
    /// the offset.
    ///
    /// # Example
    ///
    /// A schedule `0 12 * * *` with `utc_offset_seconds = 5 * 3600` (UTC+05:00)
    /// fires when the local clock reads 12:00, which corresponds to 07:00 UTC.
    /// `1_704_092_400` is 2024-01-01 07:00:00 UTC.
    pub fn matches_epoch_with_offset(&self, epoch_secs: u64, utc_offset_seconds: i32) -> bool {
        // Apply offset: shift the epoch into local time before field decomposition.
        let local_epoch = if utc_offset_seconds >= 0 {
            epoch_secs.saturating_add(utc_offset_seconds as u64)
        } else {
            epoch_secs.saturating_sub(utc_offset_seconds.unsigned_abs() as u64)
        };
        self.matches_epoch(local_epoch)
    }

    /// Find the next fire time after `after_epoch_secs`, with a UTC offset applied.
    ///
    /// Returns epoch seconds in UTC. The offset is applied only to evaluate the
    /// cron expression; the returned value is always a UTC epoch.
    pub fn next_fire_after_with_offset(
        &self,
        after_epoch_secs: u64,
        utc_offset_seconds: i32,
    ) -> Option<u64> {
        let start = (after_epoch_secs / 60 + 1) * 60;
        let max_minutes = 366 * 24 * 60;
        for i in 0..max_minutes {
            let candidate = start + i * 60;
            if self.matches_epoch_with_offset(candidate, utc_offset_seconds) {
                return Some(candidate);
            }
        }
        None
    }
}

/// Parse one cron field (e.g., "*/5", "1-3", "1,2,3", "*").
fn parse_field(field: &str, min: u8, max: u8) -> crate::Result<BTreeSet<u8>> {
    let mut result = BTreeSet::new();

    for part in field.split(',') {
        let part = part.trim();
        if part == "*" {
            for v in min..=max {
                result.insert(v);
            }
        } else if let Some(step_str) = part.strip_prefix("*/") {
            let step: u8 = step_str.parse().map_err(|_| crate::Error::BadRequest {
                detail: format!("invalid step: '{step_str}'"),
            })?;
            if step == 0 {
                return Err(crate::Error::BadRequest {
                    detail: "step cannot be zero".to_string(),
                });
            }
            let mut v = min;
            while v <= max {
                result.insert(v);
                v = v.saturating_add(step);
            }
        } else if part.contains('/') {
            // range/step: "1-10/2"
            let (range_part, step_str) =
                part.split_once('/')
                    .ok_or_else(|| crate::Error::BadRequest {
                        detail: format!("invalid field: '{part}'"),
                    })?;
            let step: u8 = step_str.parse().map_err(|_| crate::Error::BadRequest {
                detail: format!("invalid step: '{step_str}'"),
            })?;
            if step == 0 {
                return Err(crate::Error::BadRequest {
                    detail: "step cannot be zero".to_string(),
                });
            }
            let (lo, hi) = parse_range(range_part, min, max)?;
            let mut v = lo;
            while v <= hi {
                result.insert(v);
                v = v.saturating_add(step);
            }
        } else if part.contains('-') {
            let (lo, hi) = parse_range(part, min, max)?;
            for v in lo..=hi {
                result.insert(v);
            }
        } else {
            let v: u8 = part.parse().map_err(|_| crate::Error::BadRequest {
                detail: format!("invalid value: '{part}'"),
            })?;
            if v < min || v > max {
                return Err(crate::Error::BadRequest {
                    detail: format!("value {v} out of range {min}-{max}"),
                });
            }
            result.insert(v);
        }
    }

    if result.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: format!("field '{field}' produced no values"),
        });
    }
    Ok(result)
}

fn parse_range(s: &str, min: u8, max: u8) -> crate::Result<(u8, u8)> {
    let (lo_str, hi_str) = s.split_once('-').ok_or_else(|| crate::Error::BadRequest {
        detail: format!("invalid range: '{s}'"),
    })?;
    let lo: u8 = lo_str.parse().map_err(|_| crate::Error::BadRequest {
        detail: format!("invalid range start: '{lo_str}'"),
    })?;
    let hi: u8 = hi_str.parse().map_err(|_| crate::Error::BadRequest {
        detail: format!("invalid range end: '{hi_str}'"),
    })?;
    if lo < min || hi > max || lo > hi {
        return Err(crate::Error::BadRequest {
            detail: format!("range {lo}-{hi} out of bounds {min}-{max}"),
        });
    }
    Ok((lo, hi))
}

/// Convert Unix epoch seconds to (minute, hour, day, month, weekday).
/// weekday: 0=Sunday, 1=Monday, ..., 6=Saturday.
fn epoch_to_fields(epoch_secs: u64) -> (u8, u8, u8, u8, u8) {
    // Use std::time to avoid pulling in chrono.
    // Days since Unix epoch (1970-01-01, a Thursday = weekday 4).
    let total_secs = epoch_secs as i64;
    let day_secs = total_secs.rem_euclid(86_400);
    let minute = ((day_secs / 60) % 60) as u8;
    let hour = ((day_secs / 3600) % 24) as u8;

    // Date calculation (Rata Die algorithm).
    let mut days = total_secs / 86_400;
    let weekday = ((days + 4) % 7) as u8; // 1970-01-01 was Thursday (4)

    // Civil date from day count (algorithm from Howard Hinnant).
    days += 719_468;
    let era = (if days >= 0 { days } else { days - 146_096 }) / 146_097;
    let doe = (days - era * 146_097) as u32; // day of era
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u8;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u8;

    (minute, hour, day, month, weekday)
}

#[cfg(test)]
#[path = "cron_tests.rs"]
mod tests;
