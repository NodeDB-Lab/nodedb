// SPDX-License-Identifier: Apache-2.0

//! Removal of the valid-time pair from inserted rows.

use super::coerce::value_to_ms;
use super::columns::ValidColumn;
use super::error::ValidTimeWriteError;
use crate::error::{Result, SqlError};
use crate::planner::dml_helpers::ValuesCell;
use crate::types::ValidInterval;
use crate::types_expr::SqlValue;

/// Remove `_ts_valid_from` / `_ts_valid_until` from every [`ValuesCell`] row.
/// During `Describe` (`describing = true`), `NULL` placeholders are treated as
/// unset bounds so parameterized writes still return a column schema.
pub(crate) fn extract_valid_cell_rows(
    collection: &str,
    rows: &mut [Vec<(String, ValuesCell)>],
    describing: bool,
) -> Result<Vec<Option<ValidInterval>>> {
    rows.iter_mut()
        .map(|row| {
            extract_valid_row_by(
                collection,
                row,
                |cell| match cell {
                    ValuesCell::Value(v) => v,
                    ValuesCell::Default => SqlValue::Null,
                },
                describing,
            )
        })
        .collect()
}

/// Remove `_ts_valid_from` / `_ts_valid_until` from every row of an insert
/// into `collection`, and return one interval per row, in row order.
///
/// A row with neither column gets `None`. A row with `_ts_valid_from` alone
/// is open-ended. A row with `_ts_valid_until` alone is refused, and so is a
/// row whose bounds leave the interval empty.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn extract_valid_rows(
    collection: &str,
    rows: &mut [Vec<(String, SqlValue)>],
) -> Result<Vec<Option<ValidInterval>>> {
    rows.iter_mut()
        .map(|row| extract_valid_row_by(collection, row, |value| value, false))
        .collect()
}

fn extract_valid_row_by<T>(
    collection: &str,
    row: &mut Vec<(String, T)>,
    to_sql_value: impl Fn(T) -> SqlValue,
    describing: bool,
) -> Result<Option<ValidInterval>> {
    let mut from_ms = None;
    let mut until_ms = None;
    let mut seen_from = false;
    let mut seen_until = false;
    let mut saw_null_bound = false;
    let mut kept = Vec::with_capacity(row.len());
    for (name, value) in row.drain(..) {
        match ValidColumn::of(&name) {
            Some(column @ ValidColumn::From) => {
                if seen_from {
                    return Err(SqlError::Parse {
                        detail: format!(
                            "duplicate valid-time column `{name}` for collection '{collection}'"
                        ),
                    });
                }
                seen_from = true;
                let sql_val = to_sql_value(value);
                if describing && matches!(sql_val, SqlValue::Null) {
                    saw_null_bound = true;
                } else {
                    from_ms = Some(value_to_ms(collection, column, &sql_val)?);
                }
            }
            Some(column @ ValidColumn::Until) => {
                if seen_until {
                    return Err(SqlError::Parse {
                        detail: format!(
                            "duplicate valid-time column `{name}` for collection '{collection}'"
                        ),
                    });
                }
                seen_until = true;
                let sql_val = to_sql_value(value);
                if describing && matches!(sql_val, SqlValue::Null) {
                    saw_null_bound = true;
                } else {
                    until_ms = Some(value_to_ms(collection, column, &sql_val)?);
                }
            }
            None => kept.push((name, value)),
        }
    }
    *row = kept;
    if saw_null_bound && describing {
        return Ok(None);
    }
    Ok(row_interval(collection, from_ms, until_ms)?)
}

/// The interval one row inserted into `collection` takes from its
/// `_ts_valid_from` / `_ts_valid_until` bounds, in milliseconds.
///
/// A row with neither bound gets `None`. `_ts_valid_from` alone is
/// open-ended. `_ts_valid_until` alone is refused, and so are bounds that
/// leave the interval empty. The planner and every ingest that skips it
/// apply this one rule.
pub fn row_interval(
    collection: &str,
    from_ms: Option<i64>,
    until_ms: Option<i64>,
) -> std::result::Result<Option<ValidInterval>, ValidTimeWriteError> {
    match (from_ms, until_ms) {
        (None, None) => Ok(None),
        (None, Some(_)) => Err(ValidTimeWriteError::UntilWithoutFrom {
            collection: collection.to_string(),
        }),
        (Some(from_ms), until_ms) => {
            check_ordered(collection, from_ms, until_ms)?;
            Ok(Some(ValidInterval { from_ms, until_ms }))
        }
    }
}

/// Refuse bounds that leave no instant inside `[from_ms, until_ms)`.
pub(crate) fn check_ordered(
    collection: &str,
    from_ms: i64,
    until_ms: Option<i64>,
) -> std::result::Result<(), ValidTimeWriteError> {
    match until_ms {
        Some(until_ms) if from_ms >= until_ms => Err(ValidTimeWriteError::EmptyInterval {
            collection: collection.to_string(),
            from_ms,
            until_ms,
        }),
        Some(_) | None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlError;

    fn row(cells: &[(&str, SqlValue)]) -> Vec<(String, SqlValue)> {
        cells
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    #[test]
    fn each_row_gets_its_own_interval_and_loses_the_pair() {
        let mut rows = vec![
            row(&[
                ("id", SqlValue::Int(1)),
                ("_ts_valid_from", SqlValue::Int(10)),
                ("_ts_valid_until", SqlValue::Int(20)),
            ]),
            row(&[("id", SqlValue::Int(2))]),
            row(&[
                ("id", SqlValue::Int(3)),
                ("_ts_valid_from", SqlValue::Int(30)),
            ]),
        ];
        let intervals = extract_valid_rows("c", &mut rows).expect("extracts");
        assert_eq!(
            intervals,
            vec![
                Some(ValidInterval {
                    from_ms: 10,
                    until_ms: Some(20)
                }),
                None,
                Some(ValidInterval {
                    from_ms: 30,
                    until_ms: None
                }),
            ]
        );
        for row in &rows {
            assert_eq!(row.len(), 1, "only `id` stays in the row: {row:?}");
        }
    }

    #[test]
    fn until_without_from_is_refused() {
        let mut rows = vec![row(&[("_ts_valid_until", SqlValue::Int(5))])];
        let err = extract_valid_rows("c", &mut rows).expect_err("refused");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::UntilWithoutFrom { .. })
            ),
            "{err}"
        );
    }

    #[test]
    fn an_empty_interval_is_refused() {
        for (from, until) in [(5, 5), (6, 5)] {
            let mut rows = vec![row(&[
                ("_ts_valid_from", SqlValue::Int(from)),
                ("_ts_valid_until", SqlValue::Int(until)),
            ])];
            let err = extract_valid_rows("c", &mut rows).expect_err("refused");
            assert!(
                matches!(
                    err,
                    SqlError::ValidTimeWrite(ValidTimeWriteError::EmptyInterval { .. })
                ),
                "{err}"
            );
        }
    }

    #[test]
    fn describing_allows_null_valid_time_placeholders_while_execute_refuses() {
        let mut cells = vec![vec![
            ("id".to_string(), ValuesCell::Value(SqlValue::Null)),
            (
                "_ts_valid_from".to_string(),
                ValuesCell::Value(SqlValue::Null),
            ),
            (
                "_ts_valid_until".to_string(),
                ValuesCell::Value(SqlValue::Int(20)),
            ),
        ]];
        assert_eq!(
            extract_valid_cell_rows("bt", &mut cells, true).expect("Describe skips NULL"),
            vec![None]
        );
        assert_eq!(cells[0].len(), 1);

        let mut exec_cells = vec![vec![(
            "_ts_valid_from".to_string(),
            ValuesCell::Value(SqlValue::Null),
        )]];
        let err = extract_valid_cell_rows("bt", &mut exec_cells, false)
            .expect_err("Execute must still refuse NULL valid-time cell");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::NotATime { .. })
            ),
            "{err}"
        );
    }

    #[test]
    fn duplicate_valid_time_columns_are_rejected_case_insensitively() {
        let mut dup_from = vec![vec![
            ("_ts_valid_from".to_string(), SqlValue::Int(10)),
            ("_TS_VALID_FROM".to_string(), SqlValue::Int(20)),
        ]];
        let err = extract_valid_rows("bt", &mut dup_from).expect_err("duplicate from");
        assert!(matches!(err, SqlError::Parse { .. }), "{err:?}");

        let mut dup_until = vec![vec![
            ("_ts_valid_from".to_string(), SqlValue::Int(10)),
            ("_ts_valid_until".to_string(), SqlValue::Int(20)),
            ("_TS_VALID_UNTIL".to_string(), SqlValue::Int(30)),
        ]];
        let err = extract_valid_rows("bt", &mut dup_until).expect_err("duplicate until");
        assert!(matches!(err, SqlError::Parse { .. }), "{err:?}");
    }
}
