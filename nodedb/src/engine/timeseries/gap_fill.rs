// SPDX-License-Identifier: BUSL-1.1

//! Gap-fill for bucketed timeseries aggregation results.
//!
//! After time-bucket GROUP BY, some buckets may be missing (no data for that
//! interval). Gap-fill generates synthetic rows for those empty buckets using
//! one of several strategies: NULL, PREV (LOCF), LINEAR, or LITERAL.
//!
//! Operates at query time only — no storage writes.

use super::columnar_agg::AggResult;
use super::time_bucket::MAX_BUCKETS;

/// Fill strategy for missing time buckets.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GapFillStrategy {
    /// Fill with a NULL/zero aggregate (count=0).
    Null,
    /// Carry forward the last known value (Last Observation Carried Forward).
    Prev,
    /// Linear interpolation between surrounding real values.
    Linear,
    /// Fill with a constant value.
    Literal(f64),
}

impl GapFillStrategy {
    /// Parse a strategy from a SQL string.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "null" => Some(Self::Null),
            "prev" | "locf" | "previous" => Some(Self::Prev),
            "linear" | "interpolate" => Some(Self::Linear),
            _ => {
                // Try to parse as a literal f64.
                s.parse::<f64>().ok().map(Self::Literal)
            }
        }
    }
}

/// Apply gap-fill to bucketed aggregation results.
///
/// Given `buckets` sorted by timestamp, `start_ms` and `end_ms` defining the
/// full query time range, and `interval_ms` defining the bucket width:
///
/// 1. Enumerate all expected bucket timestamps in `[start_ms, end_ms)`.
/// 2. For each missing bucket, generate a synthetic `AggResult` using `strategy`.
/// 3. Return the complete sequence (real + synthetic) sorted by timestamp.
pub fn gap_fill_buckets(
    buckets: &[(i64, AggResult)],
    start_ms: i64,
    end_ms: i64,
    interval_ms: i64,
    strategy: GapFillStrategy,
) -> crate::Result<Vec<(i64, AggResult)>> {
    if interval_ms <= 0 || start_ms >= end_ms {
        return Ok(buckets.to_vec());
    }

    let first = align_bucket(start_ms, interval_ms)?;
    if first >= end_ms {
        return Ok(buckets.to_vec());
    }

    let span = i128::from(end_ms) - i128::from(first);
    let expected_buckets = ((span - 1) / i128::from(interval_ms)) + 1;
    if expected_buckets > MAX_BUCKETS as i128 {
        let value = u64::try_from(expected_buckets).unwrap_or(u64::MAX);
        return Err(crate::Error::LimitExceeded {
            limit_name: "gap_fill_buckets",
            value,
            max: MAX_BUCKETS as u64,
        });
    }

    // Build a lookup of existing buckets.
    let existing: std::collections::HashMap<i64, &AggResult> =
        buckets.iter().map(|(ts, agg)| (*ts, agg)).collect();

    // Enumerate all expected bucket timestamps.
    let mut result = Vec::with_capacity(expected_buckets as usize);
    let mut ts = first;
    while ts < end_ms {
        if let Some(agg) = existing.get(&ts) {
            result.push((ts, (*agg).clone()));
        } else {
            // Missing bucket — apply fill strategy.
            let filled = match strategy {
                GapFillStrategy::Null => null_agg(),
                GapFillStrategy::Literal(val) => literal_agg(val),
                GapFillStrategy::Prev => prev_fill(&result),
                GapFillStrategy::Linear => linear_fill(ts, &result, &existing, interval_ms, end_ms),
            };
            result.push((ts, filled));
        }
        match ts.checked_add(interval_ms) {
            Some(next) => ts = next,
            None => break,
        }
    }

    Ok(result)
}

/// Align a timestamp to the nearest bucket boundary at or before it.
fn align_bucket(ts: i64, interval_ms: i64) -> crate::Result<i64> {
    if interval_ms <= 0 {
        return Err(crate::Error::BadRequest {
            detail: format!("bucket interval must be > 0, got {interval_ms}"),
        });
    }
    let ts128 = i128::from(ts);
    let iv128 = i128::from(interval_ms);
    let aligned = ts128 - ts128.rem_euclid(iv128);
    i64::try_from(aligned).map_err(|_| crate::Error::NumericValueOutOfRange {
        detail: format!(
            "aligned bucket timestamp {aligned} for ts={ts}, interval_ms={interval_ms} overflows i64"
        ),
    })
}

/// Create a null/zero aggregate for missing buckets.
fn null_agg() -> AggResult {
    AggResult {
        count: 0,
        sum: 0.0,
        min: f64::NAN,
        max: f64::NAN,
        first: f64::NAN,
        last: f64::NAN,
    }
}

/// Create a literal-filled aggregate.
fn literal_agg(val: f64) -> AggResult {
    AggResult {
        count: 1,
        sum: val,
        min: val,
        max: val,
        first: val,
        last: val,
    }
}

/// LOCF: carry forward the last real value.
fn prev_fill(preceding: &[(i64, AggResult)]) -> AggResult {
    // Find the last real (non-zero-count) entry.
    for (_, agg) in preceding.iter().rev() {
        if agg.count > 0 {
            return agg.clone();
        }
    }
    // No prior real value: return null.
    null_agg()
}

/// Linear interpolation between surrounding real values.
fn linear_fill(
    target_ts: i64,
    preceding: &[(i64, AggResult)],
    existing: &std::collections::HashMap<i64, &AggResult>,
    interval_ms: i64,
    end_ms: i64,
) -> AggResult {
    // Find last real value before target.
    let prev = preceding.iter().rev().find(|(_, a)| a.count > 0);

    // Find next real value after target.
    let mut next: Option<(i64, &AggResult)> = None;
    let mut cur_ts = target_ts;
    while let Some(next_ts) = cur_ts.checked_add(interval_ms) {
        if next_ts >= end_ms {
            break;
        }
        if let Some(agg) = existing.get(&next_ts) {
            next = Some((next_ts, agg));
            break;
        }
        cur_ts = next_ts;
    }

    match (prev, next) {
        (Some((prev_ts, prev_agg)), Some((next_ts, next_agg))) => {
            let t = (i128::from(target_ts) - i128::from(*prev_ts)) as f64
                / (i128::from(next_ts) - i128::from(*prev_ts)) as f64;
            let avg_prev = if prev_agg.count > 0 {
                prev_agg.sum / prev_agg.count as f64
            } else {
                0.0
            };
            let avg_next = if next_agg.count > 0 {
                next_agg.sum / next_agg.count as f64
            } else {
                0.0
            };
            let interpolated = avg_prev + t * (avg_next - avg_prev);
            literal_agg(interpolated)
        }
        (Some((_, prev_agg)), None) => {
            // No next value: flat extrapolation from prev.
            prev_agg.clone()
        }
        (None, Some((_, next_agg))) => {
            // No prev value: flat extrapolation from next.
            (*next_agg).clone()
        }
        (None, None) => null_agg(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn agg(val: f64) -> AggResult {
        AggResult {
            count: 1,
            sum: val,
            min: val,
            max: val,
            first: val,
            last: val,
        }
    }

    #[test]
    fn no_gaps() {
        let buckets = vec![(0, agg(1.0)), (100, agg(2.0)), (200, agg(3.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Null).unwrap();
        assert_eq!(filled.len(), 3);
        assert_eq!(filled[0].1.sum, 1.0);
        assert_eq!(filled[2].1.sum, 3.0);
    }

    #[test]
    fn null_fill() {
        let buckets = vec![(0, agg(1.0)), (200, agg(3.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Null).unwrap();
        assert_eq!(filled.len(), 3);
        assert_eq!(filled[1].0, 100); // Gap bucket
        assert_eq!(filled[1].1.count, 0); // Null-filled
        assert!(filled[1].1.min.is_nan());
    }

    #[test]
    fn prev_fill_strategy() {
        let buckets = vec![(0, agg(10.0)), (200, agg(30.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Prev).unwrap();
        assert_eq!(filled.len(), 3);
        assert_eq!(filled[1].1.sum, 10.0); // Carried forward from bucket 0
    }

    #[test]
    fn linear_fill_strategy() {
        let buckets = vec![(0, agg(10.0)), (200, agg(30.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Linear).unwrap();
        assert_eq!(filled.len(), 3);
        // Linear interpolation: 10 + 0.5 * (30 - 10) = 20
        assert!((filled[1].1.sum - 20.0).abs() < 1e-10);
    }

    #[test]
    fn literal_fill() {
        let buckets = vec![(0, agg(1.0)), (200, agg(3.0))];
        let filled =
            gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Literal(99.0)).unwrap();
        assert_eq!(filled[1].1.sum, 99.0);
    }

    #[test]
    fn leading_gap_prev() {
        // No data at start.
        let buckets = vec![(200, agg(5.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Prev).unwrap();
        assert_eq!(filled.len(), 3);
        // Leading gaps with Prev: no prior value, should be null.
        assert_eq!(filled[0].1.count, 0);
        assert_eq!(filled[1].1.count, 0);
        assert_eq!(filled[2].1.sum, 5.0);
    }

    #[test]
    fn trailing_gap_linear() {
        // No data at end.
        let buckets = vec![(0, agg(10.0))];
        let filled = gap_fill_buckets(&buckets, 0, 300, 100, GapFillStrategy::Linear).unwrap();
        assert_eq!(filled.len(), 3);
        // Trailing gaps with Linear: flat extrapolation from last.
        assert_eq!(filled[1].1.sum, 10.0);
        assert_eq!(filled[2].1.sum, 10.0);
    }

    #[test]
    fn parse_strategies() {
        assert_eq!(GapFillStrategy::parse("null"), Some(GapFillStrategy::Null));
        assert_eq!(GapFillStrategy::parse("prev"), Some(GapFillStrategy::Prev));
        assert_eq!(GapFillStrategy::parse("LOCF"), Some(GapFillStrategy::Prev));
        assert_eq!(
            GapFillStrategy::parse("linear"),
            Some(GapFillStrategy::Linear)
        );
        assert_eq!(
            GapFillStrategy::parse("42.5"),
            Some(GapFillStrategy::Literal(42.5))
        );
        assert_eq!(GapFillStrategy::parse("not_a_strategy"), None);
    }

    #[test]
    fn align_bucket_boundary() {
        assert_eq!(align_bucket(150, 100).unwrap(), 100);
        assert_eq!(align_bucket(200, 100).unwrap(), 200);
        assert_eq!(align_bucket(0, 100).unwrap(), 0);
    }

    #[test]
    fn gap_fill_rejects_exceeding_max_buckets() {
        let at_limit =
            gap_fill_buckets(&[], 0, MAX_BUCKETS as i64, 1, GapFillStrategy::Null).unwrap();
        assert_eq!(at_limit.len(), MAX_BUCKETS);

        let err = gap_fill_buckets(&[], 0, (MAX_BUCKETS + 1) as i64, 1, GapFillStrategy::Null)
            .unwrap_err();
        assert!(matches!(err, crate::Error::LimitExceeded { .. }));
    }

    #[test]
    fn align_bucket_i64_min_pow2_and_non_pow2() {
        assert_eq!(align_bucket(i64::MIN, 64).unwrap(), i64::MIN);
        let filled =
            gap_fill_buckets(&[], i64::MIN, i64::MIN + 128, 64, GapFillStrategy::Null).unwrap();
        assert_eq!(filled.len(), 2);
        assert_eq!(filled[0].0, i64::MIN);

        let err = align_bucket(i64::MIN, 100).unwrap_err();
        assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));
        let err_fill = gap_fill_buckets(&[], i64::MIN, i64::MIN + 100, 100, GapFillStrategy::Null)
            .unwrap_err();
        assert!(matches!(
            err_fill,
            crate::Error::NumericValueOutOfRange { .. }
        ));
    }

    #[test]
    fn gap_fill_i64_max_does_not_overflow() {
        let start = i64::MAX - 50;
        let first = align_bucket(start, 100).unwrap();
        let filled = gap_fill_buckets(&[], start, i64::MAX, 100, GapFillStrategy::Linear).unwrap();
        assert_eq!(filled.len(), 2);
        assert_eq!(filled[0].0, first);
        assert_eq!(filled[1].0, first + 100);
    }
}
