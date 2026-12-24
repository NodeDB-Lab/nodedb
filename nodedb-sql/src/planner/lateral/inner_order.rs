// SPDX-License-Identifier: Apache-2.0

//! The ORDER BY of a LATERAL subquery.
//!
//! The inner scan sorts the stored inner rows before the join evaluates the
//! inner SELECT list. So a key that names an evaluated inner alias sorts by
//! that entry's expression.
//!
//! A key names inner columns unqualified, as the inner rows carry them. A key
//! names each outer column it reads by the column's marked qualifier. The
//! join binds those columns to the outer row's values before each inner scan
//! sorts.

use sqlparser::ast;

use super::inner_projection::{evaluated_alias, unqualify_inner_columns};
use super::outer_ref::marked_qualifier;
use crate::error::{Result, SqlError};
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::{Projection, SortKey, SqlExpr};

/// The sort keys of `subquery`'s ORDER BY over the inner rows.
///
/// `inner_projection` is the inner SELECT list. A bare key that names one of
/// its evaluated entries sorts by the entry's expression. `inner_names` are
/// the names the inner relation goes by inside the subquery. `ORDER BY ALL`
/// is refused.
pub(super) fn inner_order_by(
    subquery: &ast::Query,
    inner_scope: &TableScope,
    inner_projection: &[Projection],
    inner_names: &[&str],
) -> Result<Vec<SortKey>> {
    let Some(order_by) = &subquery.order_by else {
        return Ok(Vec::new());
    };
    let exprs = match &order_by.kind {
        ast::OrderByKind::Expressions(exprs) => exprs,
        ast::OrderByKind::All(_) => {
            return Err(SqlError::FeatureNotSupported {
                detail: "ORDER BY ALL is not supported; list the sort columns explicitly".into(),
            });
        }
    };
    exprs
        .iter()
        .map(|o| {
            // An evaluated entry's expression already names its columns this way.
            let expr = match evaluated_key(&o.expr, inner_projection) {
                Some(expr) => expr,
                None => {
                    let mut expr = convert_expr(&o.expr, &ColumnScope::Relations(inner_scope))?;
                    unqualify_inner_columns(&mut expr, inner_names);
                    expr
                }
            };
            Ok(SortKey {
                expr,
                ascending: sort_ascending(&o.options)?,
                nulls_first: sort_nulls_first(&o.options)?,
            })
        })
        .collect()
}

/// The expression of the aliased inner entry a bare ORDER BY key names. A
/// renamed column sorts by the column it renames.
fn evaluated_key(key: &ast::Expr, inner_projection: &[Projection]) -> Option<SqlExpr> {
    let ast::Expr::Identifier(ident) = key else {
        return None;
    };
    let name = crate::parser::normalize::normalize_ident(ident);
    evaluated_alias(inner_projection, &name)
        .cloned()
        .or_else(|| renamed_column(inner_projection, &name))
}

/// The column a renaming inner entry `alias` reads. The entry names an outer
/// column by its relation's own name, so the key takes the marked qualifier
/// the join binds.
fn renamed_column(projection: &[Projection], alias: &str) -> Option<SqlExpr> {
    projection.iter().find_map(|entry| match entry {
        Projection::Computed {
            expr: SqlExpr::Column { table, name },
            alias: own,
        } if own == alias => Some(SqlExpr::Column {
            table: table.as_deref().map(marked_qualifier),
            name: name.clone(),
        }),
        Projection::Computed { .. }
        | Projection::CpComputed { .. }
        | Projection::Column(_)
        | Projection::Star
        | Projection::QualifiedStar(_) => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use sqlparser::ast::Statement;

    #[test]
    fn order_by_all_in_lateral_is_refused() {
        let stmts = parse_sql("SELECT x FROM t").unwrap();
        let Statement::Query(query) = &stmts[0] else {
            panic!("expected query");
        };
        let mut query = (**query).clone();
        query.order_by = Some(ast::OrderBy {
            kind: ast::OrderByKind::All(ast::OrderByOptions {
                sort: None,
                nulls_first: None,
            }),
            interpolate: None,
        });
        let scope = TableScope::new();
        let err = inner_order_by(&query, &scope, &[], &["t"]).unwrap_err();
        assert!(
            matches!(err, SqlError::FeatureNotSupported { .. }),
            "{err:?}"
        );
    }
}
