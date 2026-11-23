// SPDX-License-Identifier: BUSL-1.1

//! The valid time a document write plan hands its physical op.
//!
//! `nodedb-sql` carries each row's interval apart from the row, and an
//! UPDATE's change apart from its assignments. A document op carries them
//! as typed fields, so the row body never holds `_ts_valid_from` /
//! `_ts_valid_until`.

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_sql::types::{ValidInterval, ValidIntervalAssign};

/// The interval each of `rows` document rows of a write to `collection`
/// stores, in row order. A row that names no interval stores all time.
pub(in crate::control::planner::sql_plan_convert) fn document_row_bounds(
    collection: &str,
    rows: usize,
    valid_time: &[Option<ValidInterval>],
) -> crate::Result<Vec<ValidTimeBounds>> {
    Ok(document_row_intervals(collection, rows, valid_time)?
        .into_iter()
        .map(Option::unwrap_or_default)
        .collect())
}

/// The interval each of `rows` document rows of a write to `collection`
/// names, in row order. `None` for a row that names none.
pub(in crate::control::planner::sql_plan_convert) fn document_row_intervals(
    collection: &str,
    rows: usize,
    valid_time: &[Option<ValidInterval>],
) -> crate::Result<Vec<Option<ValidTimeBounds>>> {
    if valid_time.len() != rows {
        return Err(crate::Error::PlanError {
            detail: format!(
                "write to '{collection}' carries {} valid intervals for {rows} rows",
                valid_time.len()
            ),
        });
    }
    valid_time
        .iter()
        .map(|interval| match interval {
            Some(interval) => Ok(Some(ValidTimeBounds::from_plan(
                interval.from_ms,
                interval.until_ms,
            )?)),
            None => Ok(None),
        })
        .collect()
}

/// The valid-time change of an UPDATE or `DO UPDATE SET` clause.
pub(in crate::control::planner::sql_plan_convert) fn document_change(
    assign: &ValidIntervalAssign,
) -> ValidTimeChange {
    ValidTimeChange {
        from_ms: assign.from_ms,
        until_ms: assign.until_ms,
    }
}

/// Refuse a write to the CRDT collection `collection` that `carries` a
/// valid time. A CRDT document converges by last-writer-wins full replace
/// and stores no valid interval.
pub(in crate::control::planner::sql_plan_convert) fn refuse_crdt_valid_time(
    collection: &str,
    carries: bool,
) -> crate::Result<()> {
    if !carries {
        return Ok(());
    }
    Err(crate::Error::FeatureNotSupported {
        detail: format!(
            "a write to CRDT collection '{collection}' sets _ts_valid_from or \
             _ts_valid_until: a CRDT document stores no valid time"
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_without_an_interval_stores_all_time() {
        let bounds = document_row_bounds(
            "c",
            2,
            &[
                Some(ValidInterval {
                    from_ms: 10,
                    until_ms: None,
                }),
                None,
            ],
        )
        .expect("lowers");
        assert_eq!(
            bounds,
            vec![
                ValidTimeBounds {
                    from_ms: 10,
                    until_ms: i64::MAX
                },
                ValidTimeBounds::ALL_TIME
            ]
        );
    }

    #[test]
    fn a_count_mismatch_is_a_plan_error() {
        let err = document_row_bounds("c", 2, &[None]).expect_err("refused");
        assert!(matches!(err, crate::Error::PlanError { .. }), "{err:?}");
    }

    #[test]
    fn a_crdt_write_with_valid_time_is_refused() {
        refuse_crdt_valid_time("c", false).expect("no valid time passes");
        let err = refuse_crdt_valid_time("c", true).expect_err("refused");
        assert!(
            matches!(err, crate::Error::FeatureNotSupported { .. }),
            "{err:?}"
        );
    }
}
