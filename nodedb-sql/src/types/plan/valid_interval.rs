// SPDX-License-Identifier: Apache-2.0

//! The valid-time interval a write on a bitemporal collection carries.
//!
//! The planner removes `_ts_valid_from` / `_ts_valid_until` from the row
//! and puts the coerced bounds here. Every bound is milliseconds since the
//! Unix epoch. An interval is closed-open: `[from_ms, until_ms)`.

/// The valid-time interval one written row takes.
///
/// A row with no interval carries `None` on its plan instead. The default
/// `[i64::MIN, i64::MAX)` then applies downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ValidInterval {
    /// The first instant the row is valid.
    pub from_ms: i64,
    /// The first instant the row is no longer valid. `None` is open-ended.
    pub until_ms: Option<i64>,
}

impl ValidInterval {
    /// The stored `(from_ms, until_ms)` pair of `interval`. An open end is
    /// `i64::MAX`. No interval gives all valid time, `[i64::MIN, i64::MAX)`.
    pub fn stored_bounds(interval: Option<Self>) -> (i64, i64) {
        match interval {
            Some(interval) => (interval.from_ms, interval.until_ms.unwrap_or(i64::MAX)),
            None => (i64::MIN, i64::MAX),
        }
    }
}

/// The valid-time change one `UPDATE ... SET` or `ON CONFLICT DO UPDATE`
/// makes.
///
/// A `None` bound keeps the stored bound. Both bounds `None` changes
/// nothing, which differs from setting the default interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ValidIntervalAssign {
    /// The new first valid instant, or `None` to keep the stored one.
    pub from_ms: Option<i64>,
    /// The new end of validity, or `None` to keep the stored one.
    pub until_ms: Option<i64>,
}

impl ValidIntervalAssign {
    /// True when the statement sets neither bound.
    pub fn is_unchanged(&self) -> bool {
        self.from_ms.is_none() && self.until_ms.is_none()
    }
}
