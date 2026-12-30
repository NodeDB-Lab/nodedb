// SPDX-License-Identifier: Apache-2.0

//! Every comparison path gives one answer for a schemaless field that holds
//! a value of another kind than the literal.
//!
//! The paths are the row evaluator (`SqlExpr::eval`), the decoded filter
//! (`ScanFilter::matches_value`), and the binary filter over a plain
//! MessagePack map and over a native object body. Each predicate and its
//! NOT form are checked. NOT runs on the row evaluator as `(p) = false`,
//! and on a filter path as the complement operator.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_query::{BinaryOp, SqlExpr};
use nodedb_types::Value;

/// The rows under test, one field each.
fn rows() -> Vec<(&'static str, Value, serde_json::Value)> {
    vec![
        ("age", Value::String("abc".into()), serde_json::json!("abc")),
        ("flag", Value::Bool(true), serde_json::json!(true)),
        ("n", Value::String("10".into()), serde_json::json!("10")),
    ]
}

/// The literals each field is compared against.
fn literals() -> Vec<Value> {
    vec![
        Value::Integer(5),
        Value::Integer(1),
        Value::Integer(9),
        Value::Integer(10),
        Value::String("9".into()),
        Value::String("abc".into()),
        Value::Bool(true),
        Value::Float(10.0),
    ]
}

/// The six comparison operators with their filter form and the filter form
/// of their negation.
const OPERATORS: [(BinaryOp, FilterOp, FilterOp); 6] = [
    (BinaryOp::Eq, FilterOp::Eq, FilterOp::Ne),
    (BinaryOp::NotEq, FilterOp::Ne, FilterOp::Eq),
    (BinaryOp::Gt, FilterOp::Gt, FilterOp::Lte),
    (BinaryOp::GtEq, FilterOp::Gte, FilterOp::Lt),
    (BinaryOp::Lt, FilterOp::Lt, FilterOp::Gte),
    (BinaryOp::LtEq, FilterOp::Lte, FilterOp::Gt),
];

fn crs() -> CrsContext<'static> {
    CrsContext::builtin_only()
}

/// One row in each body form the filter paths read.
struct Row {
    value: Value,
    plain: Vec<u8>,
    native: Vec<u8>,
}

impl Row {
    fn new(field: &str, value: Value, json: serde_json::Value) -> Self {
        let object = Value::Object(HashMap::from([(field.to_string(), value)]));
        let plain =
            nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({ field: json }))
                .expect("plain body");
        let native = zerompk::to_msgpack_vec(&object).expect("native body");
        Self {
            value: object,
            plain,
            native,
        }
    }

    /// Whether the row evaluator keeps the row: the predicate is `true`.
    fn row_keeps(&self, expr: &SqlExpr) -> bool {
        matches!(expr.eval(&self.value, &crs()), Ok(Value::Bool(true)))
    }

    /// The verdict of `filters` (an AND group) on every filter path. Each
    /// path must give the same verdict.
    fn filter_keeps(&self, filters: &[ScanFilter], what: &str) -> bool {
        let decoded = ScanFilter::all_match_value(filters, &self.value, &crs()).expect("decoded");
        let plain = ScanFilter::all_match_binary(filters, &self.plain, &crs()).expect("plain");
        let native = ScanFilter::all_match_binary(filters, &self.native, &crs()).expect("native");
        assert_eq!(decoded, plain, "decoded vs plain body: {what}");
        assert_eq!(decoded, native, "decoded vs native body: {what}");
        decoded
    }
}

fn column(field: &str) -> Box<SqlExpr> {
    Box::new(SqlExpr::Column(field.into()))
}

fn literal(value: &Value) -> Box<SqlExpr> {
    Box::new(SqlExpr::Literal(value.clone()))
}

fn binary(left: Box<SqlExpr>, op: BinaryOp, right: Box<SqlExpr>) -> SqlExpr {
    SqlExpr::BinaryOp { left, op, right }
}

/// `NOT expr`, as the planner lowers it: `expr = false`.
fn not(expr: SqlExpr) -> SqlExpr {
    binary(Box::new(expr), BinaryOp::Eq, literal(&Value::Bool(false)))
}

fn filter(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

fn or(clauses: Vec<Vec<ScanFilter>>) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: Value::Null,
        clauses,
        expr: None,
    }
}

/// Each comparison and its NOT form agree on every path.
#[test]
fn comparisons_and_their_negations_agree_on_every_path() {
    for (field, value, json) in rows() {
        let row = Row::new(field, value.clone(), json);
        for lit in literals() {
            for (op, filter_op, negated_op) in OPERATORS {
                let what = format!("{value:?} {op:?} {lit:?}");
                let predicate = binary(column(field), op, literal(&lit));
                let kept = row.row_keeps(&predicate);
                let negated = row.row_keeps(&not(predicate));
                assert_eq!(
                    kept,
                    row.filter_keeps(&[filter(field, filter_op, lit.clone())], &what),
                    "{what}"
                );
                assert_eq!(
                    negated,
                    row.filter_keeps(&[filter(field, negated_op, lit.clone())], &what),
                    "NOT ({what})"
                );
                let comparable = value.sql_order(&lit).is_some();
                assert_eq!(
                    kept || negated,
                    comparable,
                    "{what}: only a comparable pair decides"
                );
            }
        }
    }
}

/// `IN`, `NOT IN` and `NOT (IN)` agree on every path.
#[test]
fn in_lists_agree_on_every_path() {
    let lists = [
        vec![Value::Integer(1), Value::Integer(10)],
        vec![Value::Integer(5), Value::String("abc".into())],
        vec![Value::Bool(true), Value::Integer(7)],
        vec![Value::String("x".into())],
    ];
    for (field, value, json) in rows() {
        let row = Row::new(field, value.clone(), json);
        for list in &lists {
            let what = format!("{value:?} IN {list:?}");
            let any_eq = list
                .iter()
                .map(|item| binary(column(field), BinaryOp::Eq, literal(item)))
                .reduce(|acc, next| binary(Box::new(acc), BinaryOp::Or, Box::new(next)))
                .expect("non-empty list");
            let all_ne = list
                .iter()
                .map(|item| binary(column(field), BinaryOp::NotEq, literal(item)))
                .reduce(|acc, next| binary(Box::new(acc), BinaryOp::And, Box::new(next)))
                .expect("non-empty list");
            let array = Value::Array(list.clone());
            let in_kept = row.filter_keeps(&[filter(field, FilterOp::In, array.clone())], &what);
            let not_in_kept = row.filter_keeps(&[filter(field, FilterOp::NotIn, array)], &what);
            assert_eq!(row.row_keeps(&any_eq), in_kept, "{what}");
            assert_eq!(row.row_keeps(&all_ne), not_in_kept, "NOT IN: {what}");
            assert_eq!(row.row_keeps(&not(any_eq)), not_in_kept, "NOT (IN): {what}");
        }
    }
}

/// `BETWEEN`, `NOT BETWEEN` and `NOT (BETWEEN)` agree on every path.
#[test]
fn between_agrees_on_every_path() {
    let bounds = [
        (Value::Integer(1), Value::Integer(20)),
        (Value::Integer(1), Value::Integer(5)),
        (Value::String("a".into()), Value::String("z".into())),
        (Value::Bool(false), Value::Bool(true)),
    ];
    for (field, value, json) in rows() {
        let row = Row::new(field, value.clone(), json);
        for (low, high) in &bounds {
            let what = format!("{value:?} BETWEEN {low:?} AND {high:?}");
            let between = binary(
                Box::new(binary(column(field), BinaryOp::GtEq, literal(low))),
                BinaryOp::And,
                Box::new(binary(column(field), BinaryOp::LtEq, literal(high))),
            );
            let not_between = binary(
                Box::new(binary(column(field), BinaryOp::Lt, literal(low))),
                BinaryOp::Or,
                Box::new(binary(column(field), BinaryOp::Gt, literal(high))),
            );
            let inside = row.filter_keeps(
                &[
                    filter(field, FilterOp::Gte, low.clone()),
                    filter(field, FilterOp::Lte, high.clone()),
                ],
                &what,
            );
            let outside = row.filter_keeps(
                &[or(vec![
                    vec![filter(field, FilterOp::Lt, low.clone())],
                    vec![filter(field, FilterOp::Gt, high.clone())],
                ])],
                &what,
            );
            assert_eq!(row.row_keeps(&between), inside, "{what}");
            assert_eq!(row.row_keeps(&not_between), outside, "NOT BETWEEN: {what}");
            assert_eq!(
                row.row_keeps(&not(between)),
                outside,
                "NOT (BETWEEN): {what}"
            );
        }
    }
}

/// The verdicts the rule fixes for the three rows.
#[test]
fn the_mixed_kind_rows_decide_as_the_rule_says() {
    let age = Row::new("age", Value::String("abc".into()), serde_json::json!("abc"));
    let gt5 = binary(column("age"), BinaryOp::Gt, literal(&Value::Integer(5)));
    let le5 = binary(column("age"), BinaryOp::LtEq, literal(&Value::Integer(5)));
    assert!(!age.row_keeps(&gt5), "'abc' > 5 is NULL");
    assert!(!age.row_keeps(&not(le5)), "NOT ('abc' <= 5) is NULL");

    let flag = Row::new("flag", Value::Bool(true), serde_json::json!(true));
    let eq1 = binary(column("flag"), BinaryOp::Eq, literal(&Value::Integer(1)));
    let ne1 = binary(column("flag"), BinaryOp::NotEq, literal(&Value::Integer(1)));
    assert!(!flag.row_keeps(&eq1), "true = 1 is NULL");
    assert!(!flag.row_keeps(&not(ne1)), "NOT (true <> 1) is NULL");

    let n = Row::new("n", Value::String("10".into()), serde_json::json!("10"));
    let gt_text = binary(
        column("n"),
        BinaryOp::Gt,
        literal(&Value::String("9".into())),
    );
    let gt_number = binary(column("n"), BinaryOp::Gt, literal(&Value::Integer(9)));
    assert!(!n.row_keeps(&gt_text), "'10' > '9' compares as text");
    assert!(
        !n.row_keeps(&gt_number),
        "'10' > 9 is incomparable across text and int"
    );
}

/// `IS DISTINCT FROM` is true for an incomparable pair and never NULL.
#[test]
fn an_incomparable_pair_is_distinct() {
    for (field, value, json) in rows() {
        let row = Row::new(field, value.clone(), json);
        for lit in literals() {
            let distinct = binary(column(field), BinaryOp::IsDistinctFrom, literal(&lit));
            let not_distinct = binary(column(field), BinaryOp::IsNotDistinctFrom, literal(&lit));
            let equal = value.sql_order(&lit) == Some(std::cmp::Ordering::Equal);
            assert_eq!(
                row.row_keeps(&distinct),
                !equal,
                "{value:?} IS DISTINCT FROM {lit:?}"
            );
            assert_eq!(
                row.row_keeps(&not_distinct),
                equal,
                "{value:?} IS NOT DISTINCT FROM {lit:?}"
            );
        }
    }
}
