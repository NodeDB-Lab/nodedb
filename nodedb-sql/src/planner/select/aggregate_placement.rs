// SPDX-License-Identifier: Apache-2.0

//! Clauses that run before the rows group take no aggregate call.
//!
//! WHERE filters the input rows and GROUP BY keys them, so an aggregate has
//! no value there. PostgreSQL refuses either with SQLSTATE `42803`. An
//! aggregate inside a subquery of the clause belongs to that subquery.

use sqlparser::ast::{self, Select};

use crate::aggregate_walk::contains_aggregate;
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;

/// Refuse an aggregate call in the WHERE or GROUP BY clause of `select`.
///
/// `select` carries its positional GROUP BY keys already resolved, so
/// `GROUP BY 1` over `count(*)` reads as the aggregate it names.
pub(in crate::planner::select) fn refuse_pre_group_aggregates(
    select: &Select,
    functions: &FunctionRegistry,
) -> Result<()> {
    if let Some(selection) = &select.selection
        && contains_aggregate(selection, functions)
    {
        return Err(SqlError::AggregateInClause { clause: "WHERE" });
    }
    if let ast::GroupByExpr::Expressions(keys, _) = &select.group_by
        && keys.iter().any(|key| contains_aggregate(key, functions))
    {
        return Err(SqlError::AggregateInClause { clause: "GROUP BY" });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::functions::registry::FunctionRegistry;
    use crate::parser::statement::parse_sql;

    use super::refuse_pre_group_aggregates;

    fn check(sql: &str) -> Result<(), SqlError> {
        let statements = parse_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let Some(sqlparser::ast::Statement::Query(query)) = statements.first() else {
            panic!("{sql}: expected a query");
        };
        let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("{sql}: expected a SELECT body");
        };
        refuse_pre_group_aggregates(select, &FunctionRegistry::new())
    }

    #[test]
    fn an_aggregate_in_where_is_refused() {
        assert_eq!(
            check("SELECT 1 WHERE count(*) > 0"),
            Err(SqlError::AggregateInClause { clause: "WHERE" })
        );
        assert_eq!(
            check("SELECT id FROM t WHERE sum(n) = 1"),
            Err(SqlError::AggregateInClause { clause: "WHERE" })
        );
    }

    #[test]
    fn an_aggregate_in_group_by_is_refused() {
        assert_eq!(
            check("SELECT 1 GROUP BY count(*)"),
            Err(SqlError::AggregateInClause { clause: "GROUP BY" })
        );
    }

    #[test]
    fn an_aggregate_inside_a_where_subquery_belongs_to_the_subquery() {
        assert_eq!(check("SELECT 1 WHERE 0 < (SELECT max(n) FROM t)"), Ok(()));
        assert_eq!(
            check("SELECT 1 WHERE EXISTS (SELECT count(*) FROM t)"),
            Ok(())
        );
    }
}
