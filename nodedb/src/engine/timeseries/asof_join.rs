// SPDX-License-Identifier: BUSL-1.1

//! ASOF JOIN: temporal join for timeseries data.
//!
//! For each row in the left table, finds the closest preceding (or equal)
//! row in the right table by timestamp. Used for correlating metrics
//! from different sources at the same time points.
//!
//! Algorithm: sorted merge with binary search. Both sides must be sorted
//! by timestamp. For each left row, binary search the right side for
//! the largest timestamp <= left timestamp (within tolerance).

/// A row with a timestamp and associated data.
#[derive(Debug, Clone)]
pub struct TimestampedRow<T: Clone> {
    pub timestamp_ms: i64,
    pub data: T,
}

/// ASOF join result: left row matched with closest right row (if any).
#[derive(Debug, Clone)]
pub struct AsofMatch<L: Clone, R: Clone> {
    pub left: TimestampedRow<L>,
    pub right: Option<TimestampedRow<R>>,
}

fn within_tolerance(left_ts: i64, candidate_ts: i64, tolerance_ms: i64) -> bool {
    let gap = i128::from(left_ts) - i128::from(candidate_ts);
    gap >= 0 && (tolerance_ms == i64::MAX || gap <= i128::from(tolerance_ms))
}

/// Perform an ASOF join between two timestamp-sorted sequences.
///
/// For each row in `left`, finds the row in `right` with the largest
/// timestamp that is <= the left row's timestamp AND within `tolerance_ms`
/// (0 = exact match only, i64::MAX = unlimited tolerance).
///
/// Both `left` and `right` MUST be sorted by `timestamp_ms` ascending.
pub fn asof_join<L: Clone, R: Clone>(
    left: &[TimestampedRow<L>],
    right: &[TimestampedRow<R>],
    tolerance_ms: i64,
) -> Vec<AsofMatch<L, R>> {
    let mut results = Vec::with_capacity(left.len());
    let mut right_cursor = 0usize;

    for left_row in left {
        // Advance right cursor to the largest timestamp <= left timestamp.
        while right_cursor < right.len()
            && right[right_cursor].timestamp_ms <= left_row.timestamp_ms
        {
            right_cursor += 1;
        }
        // right_cursor now points past the last valid match.
        // The match candidate is at right_cursor - 1 (if it exists).
        let matched = if right_cursor > 0 {
            let candidate = &right[right_cursor - 1];
            if within_tolerance(left_row.timestamp_ms, candidate.timestamp_ms, tolerance_ms) {
                Some(candidate.clone())
            } else {
                None
            }
        } else {
            None
        };

        results.push(AsofMatch {
            left: left_row.clone(),
            right: matched,
        });
    }

    results
}

/// ASOF join with multiple key columns.
///
/// Groups both sides by key, then performs per-group ASOF join.
/// `key_fn` extracts the grouping key from each row's data.
pub fn asof_join_keyed<L, R, K>(
    left: &[TimestampedRow<L>],
    right: &[TimestampedRow<R>],
    tolerance_ms: i64,
    left_key: impl Fn(&L) -> K,
    right_key: impl Fn(&R) -> K,
) -> Vec<AsofMatch<L, R>>
where
    L: Clone,
    R: Clone,
    K: Eq + std::hash::Hash + Clone,
{
    use std::collections::HashMap;

    // Group right side by key.
    let mut right_groups: HashMap<K, Vec<&TimestampedRow<R>>> = HashMap::new();
    for row in right {
        right_groups
            .entry(right_key(&row.data))
            .or_default()
            .push(row);
    }

    let mut results = Vec::with_capacity(left.len());

    for left_row in left {
        let key = left_key(&left_row.data);
        let matched = if let Some(group) = right_groups.get(&key) {
            // Binary search for largest timestamp <= left timestamp.
            let target = left_row.timestamp_ms;
            let pos = group.partition_point(|r| r.timestamp_ms <= target);
            if pos > 0 {
                let candidate = group[pos - 1];
                if within_tolerance(target, candidate.timestamp_ms, tolerance_ms) {
                    Some(candidate.clone())
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        results.push(AsofMatch {
            left: left_row.clone(),
            right: matched,
        });
    }

    results
}

#[cfg(test)]
#[path = "asof_join_tests.rs"]
mod tests;
