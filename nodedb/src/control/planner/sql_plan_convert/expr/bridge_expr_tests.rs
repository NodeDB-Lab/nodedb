use std::collections::HashMap;

use nodedb_sql::types::SqlValue;
use nodedb_types::Value;

use super::*;

fn col(name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: name.into(),
    }
}

fn row() -> Value {
    Value::Object(HashMap::from([
        ("n".to_string(), Value::Integer(7)),
        ("name".to_string(), Value::String("Alice".into())),
    ]))
}

#[test]
fn an_array_with_a_column_element_is_built_per_row() {
    let expr = SqlExpr::ArrayLiteral(vec![col("n"), SqlExpr::Literal(SqlValue::Int(1))]);
    let lowered = sql_expr_to_bridge_expr(&expr);
    assert_eq!(
        lowered
            .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
            .expect("eval"),
        Value::Array(vec![Value::Integer(7), Value::Integer(1)])
    );
}

#[test]
fn a_column_cast_to_uuid_or_decimal_evaluates_typed() {
    let uuid = "550e8400-e29b-41d4-a716-446655440000";
    let row = Value::Object(HashMap::from([
        ("u".to_string(), Value::String(uuid.into())),
        ("d".to_string(), Value::String("12.345".into())),
    ]));
    let cast = |name: &str, to_type: &str| SqlExpr::Cast {
        expr: Box::new(col(name)),
        to_type: to_type.into(),
    };
    let eval = |e: SqlExpr| {
        sql_expr_to_bridge_expr(&e)
            .eval(&row, &nodedb_crs::CrsContext::builtin_only())
            .expect("eval")
    };
    assert_eq!(eval(cast("u", "UUID")), Value::Uuid(uuid.into()));
    assert_eq!(
        eval(cast("d", "NUMERIC(5,2)")),
        Value::Decimal("12.35".parse().expect("decimal"))
    );
}

#[test]
fn an_array_of_literals_folds_to_one_literal() {
    let expr = SqlExpr::ArrayLiteral(vec![
        SqlExpr::Literal(SqlValue::Int(1)),
        SqlExpr::Literal(SqlValue::Int(2)),
    ]);
    assert_eq!(
        sql_expr_to_bridge_expr(&expr),
        crate::bridge::expr_eval::SqlExpr::Literal(Value::Array(vec![
            Value::Integer(1),
            Value::Integer(2)
        ]))
    );
}

#[test]
fn like_and_not_like_evaluate_through_the_like_function() {
    let like = |negated, case_insensitive, pattern: &str| SqlExpr::Like {
        expr: Box::new(col("name")),
        pattern: Box::new(SqlExpr::Literal(SqlValue::String(pattern.into()))),
        negated,
        case_insensitive,
    };
    let eval = |e: SqlExpr| {
        sql_expr_to_bridge_expr(&e)
            .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
            .expect("eval")
    };
    assert_eq!(eval(like(false, false, "Al%")), Value::Bool(true));
    assert_eq!(eval(like(true, false, "Al%")), Value::Bool(false));
    assert_eq!(eval(like(false, true, "al%")), Value::Bool(true));
    assert_eq!(eval(like(false, false, "al%")), Value::Bool(false));
}

#[test]
fn not_is_boolean_only_and_minus_still_negates() {
    use nodedb_sql::types::UnaryOp::{Neg, Not};
    let unary = |op, operand: SqlExpr| SqlExpr::UnaryOp {
        op,
        expr: Box::new(operand),
    };
    let lit = SqlExpr::Literal;
    let eval = |e: SqlExpr| {
        sql_expr_to_bridge_expr(&e)
            .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
            .expect("eval")
    };
    assert_eq!(
        eval(unary(Not, lit(SqlValue::Bool(true)))),
        Value::Bool(false)
    );
    assert_eq!(
        eval(unary(Not, lit(SqlValue::Bool(false)))),
        Value::Bool(true)
    );
    assert_eq!(eval(unary(Not, lit(SqlValue::Null))), Value::Null);
    // A number the planner cannot type statically never comes back negated.
    assert_eq!(eval(unary(Not, col("n"))), Value::Bool(false));
    assert_eq!(eval(unary(Neg, col("n"))), Value::Integer(-7));
    let n_is_one = SqlExpr::BinaryOp {
        left: Box::new(col("n")),
        op: nodedb_sql::types::BinaryOp::Eq,
        right: Box::new(lit(SqlValue::Int(1))),
    };
    assert_eq!(eval(unary(Not, n_is_one)), Value::Bool(true));
}

#[test]
fn quantified_compare_bridges_and_evaluates_3vl() {
    let eq_any = SqlExpr::QuantifiedCompare {
        left: Box::new(col("n")),
        op: nodedb_sql::types::BinaryOp::Eq,
        all: false,
        right: Box::new(SqlExpr::ArrayLiteral(vec![
            SqlExpr::Literal(SqlValue::Int(7)),
            SqlExpr::Literal(SqlValue::Null),
        ])),
    };
    let eval = |e: SqlExpr| {
        sql_expr_to_bridge_expr(&e)
            .eval(&row(), &nodedb_crs::CrsContext::builtin_only())
            .expect("eval")
    };
    assert_eq!(eval(eq_any), Value::Bool(true));

    let miss_with_null = SqlExpr::QuantifiedCompare {
        left: Box::new(col("n")),
        op: nodedb_sql::types::BinaryOp::Eq,
        all: false,
        right: Box::new(SqlExpr::ArrayLiteral(vec![
            SqlExpr::Literal(SqlValue::Int(9)),
            SqlExpr::Literal(SqlValue::Null),
        ])),
    };
    assert_eq!(eval(miss_with_null.clone()), Value::Null);
    assert_eq!(
        eval(SqlExpr::UnaryOp {
            op: nodedb_sql::types::UnaryOp::Not,
            expr: Box::new(miss_with_null),
        }),
        Value::Null
    );
}
