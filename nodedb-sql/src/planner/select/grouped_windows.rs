// SPDX-License-Identifier: Apache-2.0

//! A grouped SELECT takes no window function.
//!
//! A window call in the SELECT list, HAVING, QUALIFY, or ORDER BY of a
//! grouped query is refused with SQLSTATE `0A000`. The supported form groups
//! in a derived table and applies the window outside. A window inside a
//! subquery of the clause belongs to that subquery.

use sqlparser::ast::{self, Select};

use super::select_stmt::has_aggregation;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::window::holds_window_call;

const REFUSAL: &str = "window functions over a grouped query are not supported; group in a derived table and apply the window outside (SELECT ... OVER (...) FROM (SELECT ... GROUP BY ...) q)";

/// Refuse a window call in the SELECT list, HAVING, QUALIFY, or ORDER BY of a grouped
/// `select`. A query that does not group is untouched.
pub(in crate::planner::select) fn refuse_grouped_windows(
    select: &Select,
    order_by: Option<&ast::OrderBy>,
    functions: &FunctionRegistry,
) -> Result<()> {
    if !has_aggregation(select, functions) {
        return Ok(());
    }
    let in_projection = holds_window_call(&select.projection);
    let in_having = holds_window_call(&select.having);
    let in_qualify = holds_window_call(&select.qualify);
    let in_order_by = order_by.is_some_and(|order_by| holds_window_call(&order_by.kind));
    if in_projection || in_having || in_qualify || in_order_by {
        return Err(SqlError::FeatureNotSupported {
            detail: REFUSAL.into(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::functions::registry::FunctionRegistry;
    use crate::parser::statement::parse_sql;

    use super::refuse_grouped_windows;

    fn check(sql: &str) -> Result<(), SqlError> {
        let statements = parse_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let Some(sqlparser::ast::Statement::Query(query)) = statements.first() else {
            panic!("{sql}: expected a query");
        };
        let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}: expected a SELECT body");
        };
        refuse_grouped_windows(select, query.order_by.as_ref(), &FunctionRegistry::new())
    }

    fn refused(sql: &str) {
        assert!(
            matches!(check(sql), Err(SqlError::FeatureNotSupported { .. })),
            "{sql}"
        );
    }

    #[test]
    fn a_window_over_an_aggregate_is_refused() {
        refused("SELECT g, SUM(SUM(v)) OVER () FROM t GROUP BY g");
    }

    #[test]
    fn a_window_over_star_is_refused() {
        refused("SELECT g, COUNT(*) OVER () FROM t GROUP BY g");
    }

    #[test]
    fn a_ranking_window_is_refused() {
        refused("SELECT g, rank() OVER (ORDER BY g) FROM t GROUP BY g");
    }

    #[test]
    fn a_window_nested_in_an_expression_is_refused() {
        refused("SELECT g, SUM(v) * 100 / SUM(SUM(v)) OVER () FROM t GROUP BY g");
    }

    #[test]
    fn a_window_in_having_is_refused() {
        refused("SELECT g FROM t GROUP BY g HAVING SUM(v) > AVG(SUM(v)) OVER ()");
    }

    #[test]
    fn a_window_in_order_by_is_refused() {
        refused("SELECT g FROM t GROUP BY g ORDER BY rank() OVER (ORDER BY g)");
    }

    #[test]
    fn a_plain_window_query_is_untouched() {
        assert_eq!(check("SELECT g, SUM(v) OVER () FROM t"), Ok(()));
        assert_eq!(
            check("SELECT id, row_number() OVER (ORDER BY id) FROM t"),
            Ok(())
        );
    }

    #[test]
    fn a_window_over_a_derived_grouped_table_is_untouched() {
        assert_eq!(
            check("SELECT g, SUM(s) OVER () FROM (SELECT g, SUM(v) s FROM t GROUP BY g) q"),
            Ok(())
        );
    }

    #[test]
    fn a_grouped_query_without_a_window_is_untouched() {
        assert_eq!(check("SELECT g, SUM(v) FROM t GROUP BY g"), Ok(()));
    }

    #[test]
    fn a_window_inside_a_subquery_belongs_to_the_subquery() {
        assert_eq!(
            check(
                "SELECT g, (SELECT max(r) FROM (SELECT rank() OVER (ORDER BY v) r FROM t) x) \
                 FROM t GROUP BY g"
            ),
            Ok(())
        );
    }
}
