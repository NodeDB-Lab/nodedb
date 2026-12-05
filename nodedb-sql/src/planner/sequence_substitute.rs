// SPDX-License-Identifier: Apache-2.0

//! Plan-time resolution of sequence accessors nested in a FROM-less
//! SELECT item.
//!
//! Each `nextval`, `currval` or `setval` call in the item becomes the
//! integer literal the catalog hands back. The walk resolves arguments
//! before the call that holds them, and sibling calls run left to right.
//! Each call runs once, so the folded item reads its value once. The
//! Control-Plane row stamp resolves accessors by the same rule.
//!
//! A subquery keeps its own accessors: it plans in a nested scope.

use crate::catalog::SqlCatalog;
use crate::types::SqlExpr;

use super::catalog_expr_fold::eval_sequence_accessor;

/// `expr` with every sequence accessor call replaced by its value.
pub(super) fn resolve_sequence_accessors(
    expr: &SqlExpr,
    catalog: &dyn SqlCatalog,
) -> crate::Result<SqlExpr> {
    let resolve = |e: &SqlExpr| resolve_sequence_accessors(e, catalog).map(Box::new);
    Ok(match expr {
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Subquery(_) | SqlExpr::Wildcard => {
            expr.clone()
        }
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: resolve(left)?,
            op: *op,
            right: resolve(right)?,
        },
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => SqlExpr::QuantifiedCompare {
            left: resolve(left)?,
            op: *op,
            all: *all,
            right: resolve(right)?,
        },
        SqlExpr::UnaryOp { op, expr } => SqlExpr::UnaryOp {
            op: *op,
            expr: resolve(expr)?,
        },
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => {
            let call = SqlExpr::Function {
                name: name.clone(),
                args: resolve_list(args, catalog)?,
                distinct: *distinct,
            };
            match eval_sequence_accessor(&call, catalog)? {
                Some(value) => SqlExpr::Literal(value),
                None => call,
            }
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => SqlExpr::Case {
            operand: operand.as_deref().map(resolve).transpose()?,
            when_then: when_then
                .iter()
                .map(|(when, then)| {
                    Ok((
                        resolve_sequence_accessors(when, catalog)?,
                        resolve_sequence_accessors(then, catalog)?,
                    ))
                })
                .collect::<crate::Result<Vec<_>>>()?,
            else_expr: else_expr.as_deref().map(resolve).transpose()?,
        },
        SqlExpr::Cast { expr, to_type } => SqlExpr::Cast {
            expr: resolve(expr)?,
            to_type: to_type.clone(),
        },
        SqlExpr::IsNull { expr, negated } => SqlExpr::IsNull {
            expr: resolve(expr)?,
            negated: *negated,
        },
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => SqlExpr::InList {
            expr: resolve(expr)?,
            list: resolve_list(list, catalog)?,
            negated: *negated,
        },
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => SqlExpr::Between {
            expr: resolve(expr)?,
            low: resolve(low)?,
            high: resolve(high)?,
            negated: *negated,
        },
        SqlExpr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => SqlExpr::Like {
            expr: resolve(expr)?,
            pattern: resolve(pattern)?,
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        SqlExpr::ArrayLiteral(items) => SqlExpr::ArrayLiteral(resolve_list(items, catalog)?),
    })
}

fn resolve_list(items: &[SqlExpr], catalog: &dyn SqlCatalog) -> crate::Result<Vec<SqlExpr>> {
    items
        .iter()
        .map(|item| resolve_sequence_accessors(item, catalog))
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use crate::types::*;

    /// A catalog of no collection and one sequence, `s`, that counts its
    /// `nextval` calls.
    #[derive(Default)]
    struct Catalog {
        last: AtomicI64,
    }

    impl SqlCatalog for Catalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            _: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok(None)
        }

        fn sequence_nextval(
            &self,
            _: nodedb_types::DatabaseId,
            _: u64,
            _: &str,
        ) -> std::result::Result<i64, crate::SqlError> {
            Ok(self.last.fetch_add(1, Ordering::SeqCst) + 1)
        }

        fn sequence_currval(
            &self,
            _: nodedb_types::DatabaseId,
            _: u64,
            _: &str,
        ) -> std::result::Result<i64, crate::SqlError> {
            Ok(self.last.load(Ordering::SeqCst))
        }
    }

    /// The values of the one folded row `sql` plans to.
    fn folded_row(sql: &str, catalog: &Catalog) -> Vec<SqlValue> {
        let mut plans = crate::plan_sql(sql, catalog).unwrap_or_else(|e| panic!("{sql}: {e}"));
        match plans.remove(0) {
            SqlPlan::ConstantResult { values, .. } => values,
            other => panic!("{sql}: expected ConstantResult, got {other:?}"),
        }
    }

    #[test]
    fn a_nested_accessor_runs_once() {
        let catalog = Catalog::default();
        let values = folded_row(
            "SELECT nextval('s') IS DISTINCT FROM 0 AS d, currval('s') AS c",
            &catalog,
        );
        assert_eq!(values, [SqlValue::Bool(true), SqlValue::Int(1)]);
        assert_eq!(catalog.last.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_nested_accessor_folds_into_arithmetic() {
        let catalog = Catalog::default();
        assert_eq!(
            folded_row("SELECT nextval('s') + 10 AS n", &catalog),
            [SqlValue::Int(11)]
        );
        assert_eq!(
            folded_row("SELECT nextval('s') IS NOT DISTINCT FROM 2 AS d", &catalog),
            [SqlValue::Bool(true)]
        );
    }
}
