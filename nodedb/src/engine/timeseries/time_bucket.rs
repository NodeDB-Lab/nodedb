// SPDX-License-Identifier: BUSL-1.1

//! `time_bucket(interval, timestamp)` function for timeseries downsampling.
//!
//! Truncates a timestamp to the start of the interval it falls in.
//! Used in `GROUP BY time_bucket('5m', ts)` for dashboard-style aggregation.
//!
//! Examples:
//! - `time_bucket('1h', 1704070800000)` → `1704067200000` (truncated to hour)
//! - `time_bucket('5m', 1704067500000)` → `1704067200000` (truncated to 5-min)
//! - `time_bucket('1d', ts)` → day start

/// Truncate a timestamp (ms) to the start of the given interval bucket.
///
/// `interval_ms` must be > 0. For calendar intervals (month/year),
/// use `time_bucket_calendar` instead.
pub fn time_bucket(interval_ms: i64, timestamp_ms: i64) -> i64 {
    if interval_ms <= 0 {
        return timestamp_ms;
    }
    (timestamp_ms / interval_ms) * interval_ms
}

/// Parse an interval string like "5m", "1h", "1d" into milliseconds.
pub fn parse_interval_ms(s: &str) -> crate::Result<i64> {
    let s = s.trim();
    if s.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: "empty interval".into(),
        });
    }

    let (num_str, unit) = if s.len() > 1 && s.as_bytes()[s.len() - 1].is_ascii_alphabetic() {
        (&s[..s.len() - 1], &s[s.len() - 1..])
    } else {
        return Err(crate::Error::BadRequest {
            detail: format!("invalid interval '{s}'"),
        });
    };

    let n: i64 = num_str.parse().map_err(|e| crate::Error::BadRequest {
        detail: format!("invalid number in interval: {e}"),
    })?;
    if n <= 0 {
        return Err(crate::Error::BadRequest {
            detail: "interval must be > 0".into(),
        });
    }

    let factor = match unit {
        "s" => 1_000,
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        "w" => 604_800_000,
        _ => {
            return Err(crate::Error::BadRequest {
                detail: format!("unknown unit '{unit}'"),
            });
        }
    };
    n.checked_mul(factor)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!("interval '{s}' overflows i64 milliseconds"),
        })
}

/// FILL strategies for time_bucket gaps.
#[derive(Debug, Clone, PartialEq)]
pub enum FillStrategy {
    /// Leave gaps as NULL.
    Null,
    /// Fill with the previous non-null value.
    Prev,
    /// Linear interpolation between surrounding values.
    Linear,
    /// Fill with a constant value.
    Constant(f64),
}

/// Apply fill strategy to a series of (bucket_start, Option<f64>) values.
///
/// `buckets` must be sorted by bucket_start. Missing buckets are NOT inserted
/// — the caller is responsible for generating the full bucket sequence.
pub fn apply_fill(values: &mut [(i64, Option<f64>)], strategy: &FillStrategy) {
    match strategy {
        FillStrategy::Null => {} // Already null.
        FillStrategy::Prev => {
            let mut prev: Option<f64> = None;
            for (_, v) in values.iter_mut() {
                if v.is_some() {
                    prev = *v;
                } else {
                    *v = prev;
                }
            }
        }
        FillStrategy::Linear => {
            // Find gaps and interpolate.
            let len = values.len();
            let mut i = 0;
            while i < len {
                if values[i].1.is_none() {
                    // Find the start and end of the gap.
                    let gap_start = i;
                    while i < len && values[i].1.is_none() {
                        i += 1;
                    }
                    let gap_end = i; // exclusive

                    // Get surrounding values for interpolation.
                    let before = if gap_start > 0 {
                        values[gap_start - 1].1
                    } else {
                        None
                    };
                    let after = if gap_end < len {
                        values[gap_end].1
                    } else {
                        None
                    };

                    if let (Some(v0), Some(v1)) = (before, after) {
                        let total_steps = (gap_end - gap_start + 1) as f64;
                        for (j, item) in values[gap_start..gap_end].iter_mut().enumerate() {
                            let t = (j + 1) as f64 / total_steps;
                            item.1 = Some(v0 + (v1 - v0) * t);
                        }
                    }
                } else {
                    i += 1;
                }
            }
        }
        FillStrategy::Constant(c) => {
            for (_, v) in values.iter_mut() {
                if v.is_none() {
                    *v = Some(*c);
                }
            }
        }
    }
}

/// Maximum number of buckets produced by [`generate_buckets`] or [`super::gap_fill::gap_fill_buckets`].
pub const MAX_BUCKETS: usize = 1_000_000;

/// Generate a full bucket sequence for a time range.
///
/// Returns bucket start timestamps from `start_ms` to `end_ms` (inclusive of start).
pub fn generate_buckets(start_ms: i64, end_ms: i64, interval_ms: i64) -> crate::Result<Vec<i64>> {
    if interval_ms <= 0 || start_ms > end_ms {
        return Ok(Vec::new());
    }
    let first = time_bucket(interval_ms, start_ms);
    if first > end_ms {
        return Ok(Vec::new());
    }
    let span = i128::from(end_ms) - i128::from(first);
    let expected_buckets = (span / i128::from(interval_ms)) + 1;
    if expected_buckets > MAX_BUCKETS as i128 {
        let value = u64::try_from(expected_buckets).unwrap_or(u64::MAX);
        return Err(crate::Error::LimitExceeded {
            limit_name: "generate_buckets",
            value,
            max: MAX_BUCKETS as u64,
        });
    }
    let mut buckets = Vec::with_capacity(expected_buckets as usize);
    let mut ts = first;
    while ts <= end_ms {
        buckets.push(ts);
        match ts.checked_add(interval_ms) {
            Some(next) => ts = next,
            None => break,
        }
    }
    Ok(buckets)
}

/// Find the most recent row per key group (equivalent to QuestDB's LATEST ON).
///
/// `data` is a slice of (timestamp, key, value) sorted by timestamp.
/// Returns one (timestamp, key, value) per unique key — the latest one.
pub fn latest_by_key<K: Eq + std::hash::Hash + Clone, V: Clone>(
    data: &[(i64, K, V)],
) -> Vec<(i64, K, V)> {
    use std::collections::HashMap;
    let mut latest: HashMap<K, (i64, K, V)> = HashMap::new();
    for (ts, key, val) in data {
        let entry = latest
            .entry(key.clone())
            .or_insert_with(|| (*ts, key.clone(), val.clone()));
        if *ts > entry.0 {
            *entry = (*ts, key.clone(), val.clone());
        }
    }
    let mut result: Vec<_> = latest.into_values().collect();
    result.sort_by_key(|(ts, _, _)| *ts);
    result
}

#[cfg(test)]
#[path = "time_bucket_tests.rs"]
mod tests;
