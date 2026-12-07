// SPDX-License-Identifier: Apache-2.0

//! The value an ungrouped aggregate subquery returns over no input rows.
//!
//! A correlated aggregate subquery decorrelates to one group per outer key.
//! An outer row with no inner rows has no group, yet PostgreSQL still
//! returns one row for it: each aggregate over empty input. `count` gives 0
//! and every other aggregate gives NULL. The planner computes that value
//! once, at plan time, so the join can attach it to an unmatched outer row.

use std::collections::HashMap;
use std::ops::ControlFlow;

use nodedb_crs::CrsContext;
use nodedb_types::Value;
use sqlparser::ast::{self, VisitMut, VisitorMut};

use crate::aggregate_walk::{aggregate_call_name, is_aggregate_call};
use crate::functions::registry::FunctionRegistry;
use crate::planner::fold_value::ndb_to_sql_value;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::SqlValue;

/// Outcome of computing an ungrouped aggregate expression over an empty group.
pub(crate) enum EmptyGroup {
    /// Folded to a constant value at plan time.
    Value(SqlValue),
    /// Raised a data evaluation error over empty input; defer to runtime so
    /// unmatched outer rows raise the exact data error instead of `0A000`.
    RuntimeExpr(Box<ast::Expr>),
    /// Cannot be folded or deferred safely (volatile, outer reference, unknown
    /// function, or unsupported syntax).
    Unsupported,
}

/// The value `expr` takes over an empty group.
///
/// Each aggregate call in `expr` is replaced by its value over empty input,
/// then the expression is evaluated by the row evaluator over an empty row.
/// An aggregate inside a nested subquery belongs to that subquery and stays.
/// A data evaluation error returns [`EmptyGroup::RuntimeExpr`] so unmatched
/// outer rows surface the real runtime error instead of `0A000`.
pub(crate) fn empty_group_value(expr: &ast::Expr, functions: &FunctionRegistry) -> EmptyGroup {
    let mut replaced = expr.clone();
    let _ = replaced.visit(&mut EmptyInput {
        functions,
        query_depth: 0,
    });
    let Ok(converted) = convert_expr(&replaced, &ColumnScope::Relations(&TableScope::new())) else {
        return EmptyGroup::Unsupported;
    };
    if crate::types::plan::expr_is_volatile(&converted) {
        return EmptyGroup::Unsupported;
    }
    let Ok(evaluable) = crate::query_expr::convert_sql_expr(&converted) else {
        return EmptyGroup::Unsupported;
    };
    let empty_row = Value::Object(HashMap::new());
    match evaluable.eval(&empty_row, &CrsContext::builtin_only()) {
        Ok(value) => EmptyGroup::Value(ndb_to_sql_value(value)),
        Err(nodedb_query::EvalError::UnknownFunction { .. }) => EmptyGroup::Unsupported,
        Err(_) => EmptyGroup::RuntimeExpr(Box::new(replaced)),
    }
}

/// Rewrites every aggregate call of the visited query level to its value
/// over empty input.
struct EmptyInput<'a> {
    functions: &'a FunctionRegistry,
    query_depth: u32,
}

impl VisitorMut for EmptyInput<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &mut ast::Query) -> ControlFlow<()> {
        self.query_depth = self.query_depth.saturating_sub(1);
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &mut ast::Expr) -> ControlFlow<()> {
        if self.query_depth == 0
            && let ast::Expr::Function(f) = expr
            && is_aggregate_call(f, self.functions)
        {
            let value = if aggregate_call_name(f) == "count" {
                ast::Value::Number("0".into(), false)
            } else {
                ast::Value::Null
            };
            *expr = ast::Expr::Value(value.into());
        }
        ControlFlow::Continue(())
    }
}

/// `value` as a SQL literal the WHERE comparison reads, or `None` for a
/// value no plain literal spells.
///
/// An integer and a decimal spell as numbers, so a `count` default stays an
/// integer. A finite float spells as its decimal digits, which compares
/// equal to the float.
pub(crate) fn literal_expr(value: &SqlValue) -> Option<ast::Expr> {
    let literal = match value {
        SqlValue::Int(i) => ast::Value::Number(i.to_string(), false),
        SqlValue::Decimal(d) => ast::Value::Number(d.to_string(), false),
        SqlValue::Float(f) if f.is_finite() => ast::Value::Number(f.to_string(), false),
        SqlValue::String(s) => ast::Value::SingleQuotedString(s.clone()),
        SqlValue::Bool(b) => ast::Value::Boolean(*b),
        SqlValue::Null => ast::Value::Null,
        SqlValue::Float(_)
        | SqlValue::Bytes(_)
        | SqlValue::Uuid(_)
        | SqlValue::Array(_)
        | SqlValue::Object(_)
        | SqlValue::Timestamp(_)
        | SqlValue::Timestamptz(_)
        | SqlValue::Geometry(_)
        | SqlValue::Duration(_) => return None,
    };
    Some(ast::Expr::Value(literal.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;

    fn item(sql: &str) -> ast::Expr {
        let statements = parse_sql(sql).expect("parse");
        let ast::Statement::Query(query) = &statements[0] else {
            panic!("expected a query");
        };
        let ast::SetExpr::Select(select) = query.body.as_ref() else {
            panic!("expected a select");
        };
        match &select.projection[0] {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => {
                e.clone()
            }
            other => panic!("expected an expression item, got {other:?}"),
        }
    }

    fn empty(sql: &str) -> EmptyGroup {
        empty_group_value(&item(sql), &FunctionRegistry::new())
    }

    /// `count` over no rows is 0. Every other aggregate is NULL.
    #[test]
    fn count_is_zero_and_other_aggregates_are_null() {
        assert!(matches!(
            empty("SELECT count(*) FROM t"),
            EmptyGroup::Value(SqlValue::Int(0))
        ));
        assert!(matches!(
            empty("SELECT count(x) FROM t"),
            EmptyGroup::Value(SqlValue::Int(0))
        ));
        for sql in [
            "SELECT max(x) FROM t",
            "SELECT sum(x) FROM t",
            "SELECT avg(x) FROM t",
            "SELECT min(x) FROM t",
        ] {
            assert!(
                matches!(empty(sql), EmptyGroup::Value(SqlValue::Null)),
                "{sql}"
            );
        }
    }

    /// The expression around the aggregates folds over their empty values.
    #[test]
    fn the_surrounding_expression_folds() {
        assert!(matches!(
            empty("SELECT coalesce(sum(x), 5) FROM t"),
            EmptyGroup::Value(SqlValue::Int(5))
        ));
        assert!(matches!(
            empty("SELECT count(*) + 1 FROM t"),
            EmptyGroup::Value(SqlValue::Int(1))
        ));
        assert!(matches!(
            empty("SELECT CASE WHEN count(*) > 1 THEN count(*) END FROM t"),
            EmptyGroup::Value(SqlValue::Null)
        ));
        assert!(matches!(
            empty("SELECT CASE WHEN count(*) < 1 THEN count(*) END FROM t"),
            EmptyGroup::Value(SqlValue::Int(0))
        ));
    }

    /// A data evaluation error defers the rewritten expression to runtime.
    #[test]
    fn an_evaluation_error_defers_to_runtime_expr() {
        assert!(matches!(
            empty("SELECT 1 / count(*) FROM t"),
            EmptyGroup::RuntimeExpr(_)
        ));
        assert!(matches!(
            empty("SELECT count(*) + CAST('x' AS INT) FROM t"),
            EmptyGroup::RuntimeExpr(_)
        ));
    }

    /// An integer default spells as a number literal.
    #[test]
    fn an_integer_spells_as_a_number() {
        let expr = literal_expr(&SqlValue::Int(0)).expect("a literal");
        assert_eq!(expr.to_string(), "0");
        assert!(literal_expr(&SqlValue::Float(f64::NAN)).is_none());
    }
}
