// SPDX-License-Identifier: BUSL-1.1

//! Time-range narrowing for timeseries scans.
//!
//! Partition pruning and the memtable's timestamp pre-filter both work off a
//! `(min, max)` envelope. That envelope is derived here, in the Data Plane,
//! from the query's own predicates on the collection's **declared** time
//! column — the one place that knows which column that is.
//!
//! Deriving it in the Control Plane would mean guessing the time column from
//! its name, which is wrong in both directions: it prunes on a column the
//! collection does not key on, and it silently gives up on any time key whose
//! name is not one of a handful of conventional spellings.
//!
//! The envelope is inclusive. A strict comparison on a literal that names a
//! whole millisecond narrows it by exactly one stored millisecond:
//! `ts < 3600000` is `ts <= 3599999`. AUTO_TIER routing reads the envelope
//! as the query's exact bounds, so an aligned strict bound must stay aligned.
//! A literal with a sub-millisecond part narrows to its millisecond and no
//! further, so the envelope never drops a row the predicate keeps. The exact
//! predicate is still evaluated per row afterwards. A too-wide envelope costs
//! I/O; a too-narrow one loses rows.

use nodedb_types::datetime::NdbDateTime;
use nodedb_types::value::Value;

use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::engine::timeseries::columnar_memtable::TimeKind;

/// Narrow `plan_range` with every bound the query places on the time key
/// named by `time_key`, lowering each literal to stored milliseconds by the
/// key's kind.
///
/// Returns `plan_range` unchanged when the collection has no declared time
/// key, or when no predicate references it. A literal the kind cannot lower
/// narrows nothing: the exact predicate still decides each row afterwards.
pub(in crate::data::executor) fn narrow_time_range(
    plan_range: (i64, i64),
    filters: &[ScanFilter],
    time_key: Option<(&str, TimeKind)>,
) -> (i64, i64) {
    let Some((time_key, kind)) = time_key else {
        return plan_range;
    };
    let (mut min_ts, mut max_ts) = plan_range;
    for filter in filters {
        if !filter.field.eq_ignore_ascii_case(time_key) {
            continue;
        }
        let Some(ms) = kind.literal_ms(&filter.value) else {
            continue;
        };
        let whole = is_whole_ms(&filter.value);
        match filter.op {
            FilterOp::Gt | FilterOp::Gte => {
                let lower = if filter.op == FilterOp::Gt && whole {
                    ms.saturating_add(1)
                } else {
                    ms
                };
                if lower > min_ts {
                    min_ts = lower;
                }
            }
            FilterOp::Lt | FilterOp::Lte => {
                let upper = if filter.op == FilterOp::Lt && whole {
                    ms.saturating_sub(1)
                } else {
                    ms
                };
                if upper < max_ts {
                    max_ts = upper;
                }
            }
            FilterOp::Eq => {
                if ms > min_ts {
                    min_ts = ms;
                }
                if ms < max_ts {
                    max_ts = ms;
                }
            }
            _ => {}
        }
    }
    (min_ts, max_ts)
}

/// Whether a time literal names a whole millisecond, so the stored
/// millisecond it lowers to is the literal itself, with nothing truncated.
pub(super) fn is_whole_ms(value: &Value) -> bool {
    match value {
        Value::Integer(_) => true,
        Value::Float(ms) => ms.is_finite() && ms.fract() == 0.0,
        Value::DateTime(at) | Value::NaiveDateTime(at) => at.micros.rem_euclid(1_000) == 0,
        Value::String(text) => {
            NdbDateTime::parse(text).is_some_and(|at| at.micros.rem_euclid(1_000) == 0)
        }
        // Any other value lowers to no millisecond, so no bound is taken
        // from it.
        _ => false,
    }
}

#[cfg(test)]
#[path = "time_range_tests.rs"]
mod tests;
