// SPDX-License-Identifier: BUSL-1.1

//! Bitemporal row-visibility predicate for system-time / valid-time queries.

/// Extract the system-time ordinal (`_ts_system`) of a columnar row for
/// audit-log ordering. Rows missing the column (non-bitemporal, or the
/// column index is `None`) sort first via `i64::MIN`.
pub(super) fn row_system_time(
    row: &[nodedb_types::value::Value],
    ts_system_idx: Option<usize>,
) -> i64 {
    match ts_system_idx.and_then(|i| row.get(i)) {
        Some(nodedb_types::value::Value::Integer(i)) => *i,
        _ => i64::MIN,
    }
}

/// Bitemporal row-level visibility predicate.
///
/// - `system_as_of`: when `Some`, the system-time ordinal cutoff
///   (`SystemTimeScope::as_of_ordinal`). A row whose `_ts_system` ordinal
///   exceeds it is hidden (written after the query's system-time cut).
/// - `valid_at_ms`: when `Some`, the row's
///   `[_ts_valid_from, _ts_valid_until)` interval must contain this
///   point.
///
/// Rows from non-bitemporal collections have no `_ts_system` column and
/// all three indices are `None`; the function returns `true` unconditionally.
pub(in crate::data::executor) fn bitemporal_row_visible(
    row: &[nodedb_types::value::Value],
    ts_system_idx: Option<usize>,
    ts_valid_from_idx: Option<usize>,
    ts_valid_until_idx: Option<usize>,
    system_as_of: Option<i64>,
    valid_at_ms: Option<i64>,
) -> bool {
    use nodedb_types::value::Value;
    if let Some(cutoff) = system_as_of
        && let Some(idx) = ts_system_idx
        && let Some(v) = row.get(idx)
    {
        let Value::Integer(ordinal) = v else {
            return false;
        };
        if *ordinal > cutoff {
            return false;
        }
    }
    if let Some(point) = valid_at_ms {
        let vf = ts_valid_from_idx
            .and_then(|i| row.get(i))
            .and_then(|v| match v {
                Value::Integer(i) => Some(*i),
                Value::DateTime(dt) => Some(dt.micros / 1000),
                _ => None,
            })
            .unwrap_or(i64::MIN);
        let vu = ts_valid_until_idx
            .and_then(|i| row.get(i))
            .and_then(|v| match v {
                Value::Integer(i) => Some(*i),
                Value::DateTime(dt) => Some(dt.micros / 1000),
                _ => None,
            })
            .unwrap_or(i64::MAX);
        if point < vf || point >= vu {
            return false;
        }
    }
    true
}

#[cfg(test)]
#[path = "bitemporal_tests.rs"]
mod tests;
