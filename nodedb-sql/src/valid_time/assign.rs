// SPDX-License-Identifier: Apache-2.0

//! Removal of the valid-time pair from `SET` assignments.

use nodedb_crs::CrsContext;

use super::coerce::{not_a_time, value_to_ms};
use super::columns::ValidColumn;
use super::rows::check_ordered;
use crate::error::{Result, SqlError};
use crate::planner::const_fold::fold_constant_default;
use crate::types::ValidIntervalAssign;
use crate::types_expr::SqlExpr;

/// Remove `_ts_valid_from` / `_ts_valid_until` from the `SET` assignments
/// of a write to `collection`, and return the valid-time change they make.
///
/// Either bound can be set alone. A bound left out keeps its stored value.
/// During `Describe` (`describing = true`), `NULL` placeholders are skipped so
/// parameterized assignments describe cleanly.
pub(crate) fn extract_valid_assign(
    collection: &str,
    assignments: &mut Vec<(String, SqlExpr)>,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<ValidIntervalAssign> {
    let mut assign = ValidIntervalAssign::default();
    let mut seen_from = false;
    let mut seen_until = false;
    let mut kept = Vec::with_capacity(assignments.len());
    for (name, expr) in assignments.drain(..) {
        if name.contains(',')
            && let Some(column) = name.split(',').find_map(ValidColumn::of)
        {
            return Err(not_a_time(collection, column, "a tuple assignment"));
        }
        let Some(column) = ValidColumn::of(&name) else {
            kept.push((name, expr));
            continue;
        };
        let seen = match column {
            ValidColumn::From => &mut seen_from,
            ValidColumn::Until => &mut seen_until,
        };
        if std::mem::replace(seen, true) {
            return Err(SqlError::Parse {
                detail: format!(
                    "duplicate valid-time column `{name}` for collection '{collection}'"
                ),
            });
        }
        let Some(value) = fold_constant_default(&expr, crs)? else {
            return Err(not_a_time(
                collection,
                column,
                "an expression that reads the row",
            ));
        };
        if describing && matches!(value, crate::types_expr::SqlValue::Null) {
            continue;
        }
        let ms = value_to_ms(collection, column, &value)?;
        match column {
            ValidColumn::From => assign.from_ms = Some(ms),
            ValidColumn::Until => assign.until_ms = Some(ms),
        }
    }
    *assignments = kept;
    if let Some(from_ms) = assign.from_ms {
        check_ordered(collection, from_ms, assign.until_ms)?;
    }
    Ok(assign)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::SqlError;
    use crate::types_expr::SqlValue;
    use crate::valid_time::ValidTimeWriteError;

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    #[test]
    fn one_bound_alone_is_a_partial_change() {
        let mut assignments = vec![
            ("v".to_string(), SqlExpr::Literal(SqlValue::Int(1))),
            (
                "_ts_valid_until".to_string(),
                SqlExpr::Literal(SqlValue::Int(99)),
            ),
        ];
        let assign = extract_valid_assign("c", &mut assignments, &crs(), false).expect("extracts");
        assert_eq!(
            assign,
            ValidIntervalAssign {
                from_ms: None,
                until_ms: Some(99)
            }
        );
        assert_eq!(assignments.len(), 1);
    }

    #[test]
    fn no_valid_column_is_no_change() {
        let mut assignments = vec![("v".to_string(), SqlExpr::Literal(SqlValue::Int(1)))];
        let assign = extract_valid_assign("c", &mut assignments, &crs(), false).expect("extracts");
        assert!(assign.is_unchanged());
        assert_eq!(assignments.len(), 1);
    }

    #[test]
    fn a_value_that_reads_the_row_is_refused() {
        let mut assignments = vec![(
            "_ts_valid_from".to_string(),
            SqlExpr::Column {
                table: None,
                name: "v".into(),
            },
        )];
        let err = extract_valid_assign("c", &mut assignments, &crs(), false).expect_err("refused");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::NotATime { .. })
            ),
            "{err}"
        );
    }

    #[test]
    fn describing_skips_null_valid_time_assignment_placeholders() {
        let mut assignments = vec![
            (
                "_ts_valid_from".to_string(),
                SqlExpr::Literal(SqlValue::Null),
            ),
            (
                "_ts_valid_until".to_string(),
                SqlExpr::Literal(SqlValue::Null),
            ),
            ("v".to_string(), SqlExpr::Literal(SqlValue::Int(1))),
        ];
        let assign =
            extract_valid_assign("c", &mut assignments, &crs(), true).expect("Describe skips");
        assert!(assign.is_unchanged());
        assert_eq!(assignments.len(), 1);

        let mut exec_assignments = vec![(
            "_ts_valid_from".to_string(),
            SqlExpr::Literal(SqlValue::Null),
        )];
        let err = extract_valid_assign("c", &mut exec_assignments, &crs(), false)
            .expect_err("Execute must still refuse NULL valid-time assignment");
        assert!(
            matches!(
                err,
                SqlError::ValidTimeWrite(ValidTimeWriteError::NotATime { .. })
            ),
            "{err}"
        );
    }

    #[test]
    fn a_bound_set_twice_is_refused() {
        let mut assignments = vec![
            (
                "_ts_valid_from".to_string(),
                SqlExpr::Literal(crate::types_expr::SqlValue::Int(10)),
            ),
            (
                "_TS_VALID_FROM".to_string(),
                SqlExpr::Literal(crate::types_expr::SqlValue::Int(20)),
            ),
        ];
        let err = extract_valid_assign("bt", &mut assignments, &crs(), false)
            .expect_err("a repeated bound is refused");
        assert!(matches!(err, crate::error::SqlError::Parse { .. }), "{err}");
    }
}
