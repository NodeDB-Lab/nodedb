// SPDX-License-Identifier: Apache-2.0

//! The clauses of a SELECT that hold no window call.
//!
//! A window function runs over the rows WHERE and GROUP BY keep, so neither
//! clause has a window value to read. PostgreSQL refuses both with SQLSTATE
//! `42P20`. NodeDB evaluates windows for the SELECT list only, over the rows
//! of a FROM clause. ORDER BY, QUALIFY and a FROM-less list are refused with
//! `0A000` and name the form that works.

use sqlparser::ast::{self, Select};

use crate::error::{Result, SqlError};
use crate::planner::window::holds_window_call;

/// Refuse each window call of `select` and its ORDER BY that no plan
/// evaluates, and QUALIFY, which no plan applies.
///
/// Runs after `refuse_grouped_windows`, which owns every window of a grouped
/// query's SELECT list, HAVING, QUALIFY and ORDER BY.
pub(in crate::planner::select) fn refuse_misplaced_windows(
    select: &Select,
    order_by: Option<&ast::OrderBy>,
) -> Result<()> {
    if holds_window_call(&select.selection) {
        return Err(no_window_value("WHERE"));
    }
    if holds_window_call(&select.group_by) {
        return Err(no_window_value("GROUP BY"));
    }
    if holds_window_call(&select.named_window) {
        return Err(no_window_value("window definitions"));
    }
    let detail = if select.qualify.is_some() {
        "QUALIFY is not supported; give the window an alias in a derived table and filter on it \
         outside (SELECT ... FROM (SELECT ..., f() OVER (...) AS w FROM t) q WHERE w ...)"
    } else if select.from.is_empty() && holds_window_call(&select.projection) {
        "a window function in a SELECT without FROM is not supported; select FROM a table or a \
         derived table"
    } else if order_by.is_some_and(|order_by| holds_window_call(&order_by.kind)) {
        "a window function in ORDER BY is not supported; give the window an alias in the SELECT \
         list and order by the alias"
    } else {
        return Ok(());
    };
    Err(SqlError::FeatureNotSupported {
        detail: detail.into(),
    })
}

fn no_window_value(clause: &str) -> SqlError {
    SqlError::WindowingError {
        detail: format!(
            "window functions are not allowed in {clause}; compute the window in a derived table \
             and read it outside"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;

    fn check(sql: &str) -> Result<()> {
        let statements = parse_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let Some(ast::Statement::Query(query)) = statements.first() else {
            panic!("{sql}: expected a query");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}: expected a SELECT body");
        };
        refuse_misplaced_windows(select, query.order_by.as_ref())
    }

    /// Mutation: drop the WHERE arm, and `SUM(a) OVER () = 1` answers no rows.
    #[test]
    fn a_clause_with_no_window_value_is_a_windowing_error() {
        for sql in [
            "SELECT id FROM t WHERE ROW_NUMBER() OVER () = 1",
            "SELECT id FROM t WHERE SUM(a) OVER () = 1",
            "SELECT 1 FROM t GROUP BY ROW_NUMBER() OVER ()",
            "SELECT SUM(a) OVER w FROM t WINDOW w AS (ORDER BY RANK() OVER ())",
        ] {
            assert!(
                matches!(check(sql), Err(SqlError::WindowingError { .. })),
                "{sql}"
            );
        }
    }

    /// Mutation: drop the QUALIFY arm, and the clause is read as absent.
    #[test]
    fn an_unsupported_place_names_the_form_that_works() {
        for (sql, token) in [
            (
                "SELECT id FROM t QUALIFY ROW_NUMBER() OVER () = 1",
                "QUALIFY",
            ),
            ("SELECT id FROM t QUALIFY id = 1", "QUALIFY"),
            ("SELECT ROW_NUMBER() OVER ()", "without FROM"),
            (
                "SELECT id FROM t ORDER BY RANK() OVER (ORDER BY a)",
                "alias",
            ),
        ] {
            match check(sql) {
                Err(SqlError::FeatureNotSupported { detail }) => {
                    assert!(detail.contains(token), "{sql}: {detail}")
                }
                other => panic!("{sql}: {other:?}"),
            }
        }
    }

    #[test]
    fn a_window_in_the_select_list_or_in_a_subquery_is_untouched() {
        for sql in [
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) + 1 AS n FROM t ORDER BY n",
            "SELECT id FROM t WHERE id IN (SELECT RANK() OVER (ORDER BY v) FROM u)",
        ] {
            assert_eq!(check(sql), Ok(()), "{sql}");
        }
    }
}
