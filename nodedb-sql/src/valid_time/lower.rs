// SPDX-License-Identifier: Apache-2.0

//! The valid-time cells a columnar or timeseries ingest reads from the row.
//!
//! The plan carries each interval apart from its row. The columnar and
//! timeseries Data Plane ingests read `_ts_valid_from` / `_ts_valid_until`
//! from the row itself, so a converter lowering one of those plans writes
//! the interval back into the row with these helpers.

use std::borrow::Cow;

use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};

use super::error::ValidTimeWriteError;
use crate::error::Result;
use crate::types::{ValidInterval, ValidIntervalAssign};
use crate::types_expr::{SqlExpr, SqlValue};

/// One written row: `(column, value)` pairs.
type Row = Vec<(String, SqlValue)>;

/// `rows` of a write to `collection` with each row's interval written back
/// as `_ts_valid_from` and, when bounded, `_ts_valid_until` cells.
///
/// `valid_time` holds one entry per row, in row order. The rows are
/// borrowed unchanged when no row carries an interval.
pub fn rows_with_valid_time<'a>(
    collection: &str,
    rows: &'a [Row],
    valid_time: &[Option<ValidInterval>],
) -> Result<Cow<'a, [Row]>> {
    if valid_time.len() != rows.len() {
        return Err(ValidTimeWriteError::IntervalCountMismatch {
            collection: collection.to_string(),
            rows: rows.len(),
            intervals: valid_time.len(),
        }
        .into());
    }
    if valid_time.iter().all(Option::is_none) {
        return Ok(Cow::Borrowed(rows));
    }
    let lowered = rows
        .iter()
        .zip(valid_time)
        .map(|(row, interval)| {
            let mut row = row.clone();
            if let Some(interval) = interval {
                row.push((TS_VALID_FROM.to_string(), SqlValue::Int(interval.from_ms)));
                if let Some(until_ms) = interval.until_ms {
                    row.push((TS_VALID_UNTIL.to_string(), SqlValue::Int(until_ms)));
                }
            }
            row
        })
        .collect();
    Ok(Cow::Owned(lowered))
}

/// `assignments` with each bound `assign` sets written back as a literal
/// `_ts_valid_from` / `_ts_valid_until` assignment.
///
/// The assignments are borrowed unchanged when `assign` sets no bound.
pub fn assignments_with_valid_time<'a>(
    assignments: &'a [(String, SqlExpr)],
    assign: &ValidIntervalAssign,
) -> Cow<'a, [(String, SqlExpr)]> {
    if assign.is_unchanged() {
        return Cow::Borrowed(assignments);
    }
    let mut lowered = assignments.to_vec();
    if let Some(from_ms) = assign.from_ms {
        lowered.push((
            TS_VALID_FROM.to_string(),
            SqlExpr::Literal(SqlValue::Int(from_ms)),
        ));
    }
    if let Some(until_ms) = assign.until_ms {
        lowered.push((
            TS_VALID_UNTIL.to_string(),
            SqlExpr::Literal(SqlValue::Int(until_ms)),
        ));
    }
    Cow::Owned(lowered)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id_row(id: i64) -> Row {
        vec![("id".to_string(), SqlValue::Int(id))]
    }

    #[test]
    fn each_interval_returns_to_its_own_row() {
        let rows = vec![id_row(1), id_row(2)];
        let valid_time = [
            Some(ValidInterval {
                from_ms: 10,
                until_ms: Some(20),
            }),
            None,
        ];
        let lowered = rows_with_valid_time("c", &rows, &valid_time).expect("lowers");
        assert_eq!(
            lowered[0],
            vec![
                ("id".to_string(), SqlValue::Int(1)),
                (TS_VALID_FROM.to_string(), SqlValue::Int(10)),
                (TS_VALID_UNTIL.to_string(), SqlValue::Int(20)),
            ]
        );
        assert_eq!(lowered[1], id_row(2));
    }

    #[test]
    fn rows_without_intervals_are_borrowed() {
        let rows = vec![id_row(1)];
        let lowered = rows_with_valid_time("c", &rows, &[None]).expect("lowers");
        assert!(matches!(lowered, Cow::Borrowed(_)));
    }

    #[test]
    fn a_count_mismatch_is_refused() {
        let rows = vec![id_row(1)];
        assert!(rows_with_valid_time("c", &rows, &[]).is_err());
    }

    #[test]
    fn a_partial_assign_writes_only_its_bound() {
        let assign = ValidIntervalAssign {
            from_ms: None,
            until_ms: Some(9),
        };
        let lowered = assignments_with_valid_time(&[], &assign);
        assert_eq!(lowered.len(), 1);
        assert_eq!(lowered[0].0, TS_VALID_UNTIL);
        assert!(matches!(lowered[0].1, SqlExpr::Literal(SqlValue::Int(9))));
        assert!(matches!(
            assignments_with_valid_time(&[], &ValidIntervalAssign::default()),
            Cow::Borrowed(_)
        ));
    }
}
