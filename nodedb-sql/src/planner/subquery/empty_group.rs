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
use nodedb_query::EvalError;
use nodedb_types::Value;
use sqlparser::ast::{self, VisitMut, VisitorMut};

use crate::aggregate_walk::{aggregate_call_name, is_aggregate_call};
use crate::functions::registry::FunctionRegistry;
use crate::planner::fold_value::ndb_to_sql_value;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::SqlValue;

/// Result of folding a scalar subquery expression over an empty input group.
#[derive(Debug, Clone)]
pub(crate) enum EmptyGroupValue {
    /// Folded to a literal-spellable SQL constant (or SQL NULL).
    Value(SqlValue),
    /// Evaluation hit a runtime data exception (e.g. `1 / count(*)`) or
    /// produced a non-spellable value; keep the substituted AST so the row
    /// evaluator raises or materializes it only when an empty group occurs.
    RuntimeExpr(Box<ast::Expr>),
}

/// The value `expr` takes over an empty group, or `None` when the planner
/// cannot analyze it as an empty-group constant or deferred runtime expression.
///
/// Each aggregate call in `expr` is replaced by its value over empty input,
/// then the expression is evaluated by the row evaluator over an empty row.
/// Runtime data exceptions (such as `1 / count(*)`) defer via
/// [`EmptyGroupValue::RuntimeExpr`] so only rows with an empty inner group hit
/// the error. A column outside every aggregate, a nested subquery, a volatile
/// call, or an unknown function gives `None`.
pub(crate) fn empty_group_value(
    expr: &ast::Expr,
    functions: &FunctionRegistry,
) -> Option<EmptyGroupValue> {
    let mut replaced = expr.clone();
    let _ = replaced.visit(&mut EmptyInput {
        functions,
        query_depth: 0,
    });
    let converted = convert_expr(&replaced, &ColumnScope::Relations(&TableScope::new())).ok()?;
    if crate::types::plan::expr_is_volatile(&converted) {
        return None;
    }
    let evaluable = crate::query_expr::convert_sql_expr(&converted).ok()?;
    let empty_row = Value::Object(HashMap::new());
    match evaluable.eval(&empty_row, &CrsContext::builtin_only()) {
        Ok(val) => {
            let sql_val = ndb_to_sql_value(val);
            if matches!(sql_val, SqlValue::Null) || literal_expr(&sql_val).is_some() {
                Some(EmptyGroupValue::Value(sql_val))
            } else {
                Some(EmptyGroupValue::RuntimeExpr(Box::new(replaced)))
            }
        }
        Err(err) => match err {
            EvalError::DivisionByZero
            | EvalError::VectorDimensionMismatch { .. }
            | EvalError::ArgumentType { .. }
            | EvalError::InvalidJsonPath { .. }
            | EvalError::NumericOverflow { .. }
            | EvalError::Crs { .. }
            | EvalError::MixedSrid { .. }
            | EvalError::Transform { .. }
            | EvalError::Geometry { .. }
            | EvalError::ArgumentValue { .. }
            | EvalError::InvalidTextRepresentation { .. }
            | EvalError::InvalidDatetimeFormat { .. }
            | EvalError::NumericFieldOverflow { .. }
            | EvalError::OutOfRange(_)
            | EvalError::NumericSpecialValue { .. }
            | EvalError::MathDomain(_) => Some(EmptyGroupValue::RuntimeExpr(Box::new(replaced))),
            EvalError::UnknownFunction { .. } => None,
        },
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

    fn empty(sql: &str) -> Option<SqlValue> {
        match empty_group_value(&item(sql), &FunctionRegistry::new()) {
            Some(EmptyGroupValue::Value(v)) => Some(v),
            _ => None,
        }
    }

    /// `count` over no rows is 0. Every other aggregate is NULL.
    #[test]
    fn count_is_zero_and_other_aggregates_are_null() {
        assert!(matches!(
            empty("SELECT count(*) FROM t"),
            Some(SqlValue::Int(0))
        ));
        assert!(matches!(
            empty("SELECT count(x) FROM t"),
            Some(SqlValue::Int(0))
        ));
        for sql in [
            "SELECT max(x) FROM t",
            "SELECT sum(x) FROM t",
            "SELECT avg(x) FROM t",
            "SELECT min(x) FROM t",
        ] {
            assert!(matches!(empty(sql), Some(SqlValue::Null)), "{sql}");
        }
    }

    /// The expression around the aggregates folds over their empty values.
    #[test]
    fn the_surrounding_expression_folds() {
        assert!(matches!(
            empty("SELECT coalesce(sum(x), 5) FROM t"),
            Some(SqlValue::Int(5))
        ));
        assert!(matches!(
            empty("SELECT count(*) + 1 FROM t"),
            Some(SqlValue::Int(1))
        ));
        assert!(matches!(
            empty("SELECT CASE WHEN count(*) > 1 THEN count(*) END FROM t"),
            Some(SqlValue::Null)
        ));
        assert!(matches!(
            empty("SELECT CASE WHEN count(*) < 1 THEN count(*) END FROM t"),
            Some(SqlValue::Int(0))
        ));
    }

    /// A runtime data error over empty input defers to runtime evaluation.
    #[test]
    fn runtime_evaluation_error_defers_to_runtime_expr() {
        let res = empty_group_value(
            &item("SELECT 1 / count(*) FROM t"),
            &FunctionRegistry::new(),
        );
        assert!(
            matches!(res, Some(EmptyGroupValue::RuntimeExpr(_))),
            "expected RuntimeExpr, got {res:?}"
        );
    }

    #[test]
    fn volatile_or_outer_column_gives_none() {
        assert!(
            empty_group_value(&item("SELECT random() FROM t"), &FunctionRegistry::new()).is_none()
        );
        assert!(
            empty_group_value(
                &item("SELECT a + count(*) FROM t"),
                &FunctionRegistry::new()
            )
            .is_none()
        );
    }

    /// An integer default spells as a number literal.
    #[test]
    fn an_integer_spells_as_a_number() {
        let expr = literal_expr(&SqlValue::Int(0)).expect("a literal");
        assert_eq!(expr.to_string(), "0");
        assert!(literal_expr(&SqlValue::Float(f64::NAN)).is_none());
    }
}
