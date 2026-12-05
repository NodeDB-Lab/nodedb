// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::truth::Truth;
use nodedb_types::Value;
use nodedb_types::datetime::NdbDateTime;

fn round_trip(filter: &ScanFilter) -> ScanFilter {
    let bytes = zerompk::to_msgpack_vec(filter).expect("encode");
    zerompk::from_msgpack(&bytes).expect("decode")
}

fn compare(op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: "captured_at".into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

#[test]
fn naive_instant_crosses_the_bridge_typed() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let back = round_trip(&compare(FilterOp::Gte, Value::NaiveDateTime(at)));
    assert_eq!(back.op, FilterOp::Gte);
    assert_eq!(back.field, "captured_at");
    assert_eq!(back.value, Value::NaiveDateTime(at));
}

#[test]
fn utc_instant_crosses_the_bridge_typed() {
    let at = NdbDateTime::from_micros(-86_400_000_000);
    let back = round_trip(&compare(FilterOp::Lt, Value::DateTime(at)));
    assert_eq!(back.value, Value::DateTime(at));
}

#[test]
fn bytes_cross_the_bridge_as_bytes() {
    let back = round_trip(&compare(FilterOp::Eq, Value::Bytes(vec![0, 159, 146, 150])));
    assert_eq!(back.value, Value::Bytes(vec![0, 159, 146, 150]));
}

#[test]
fn nested_clauses_keep_typed_values() {
    let at = NdbDateTime::from_micros(1_000_000);
    let filter = ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: Value::Null,
        clauses: vec![
            vec![compare(FilterOp::Gt, Value::NaiveDateTime(at))],
            vec![compare(
                FilterOp::In,
                Value::Array(vec![Value::DateTime(at)]),
            )],
        ],
        expr: None,
    };
    let back = round_trip(&filter);
    assert_eq!(back.op, FilterOp::Or);
    assert_eq!(back.clauses[0][0].value, Value::NaiveDateTime(at));
    assert_eq!(
        back.clauses[1][0].value,
        Value::Array(vec![Value::DateTime(at)])
    );
}

#[test]
fn every_operator_name_round_trips_through_the_wire() {
    for name in [
        "eq",
        "ne",
        "gt",
        "gte",
        "lt",
        "lte",
        "contains",
        "like",
        "not_like",
        "ilike",
        "not_ilike",
        "in",
        "not_in",
        "is_null",
        "is_not_null",
        "array_contains",
        "array_contains_all",
        "array_overlap",
        "match_all",
        "exists",
        "not_exists",
        "or",
        "not",
        "expr",
        "gt_col",
        "gte_col",
        "lt_col",
        "lte_col",
        "eq_col",
        "ne_col",
    ] {
        let op = FilterOp::parse(name).expect(name);
        let back = round_trip(&compare(op, Value::Null));
        assert_eq!(back.op, op, "{name}");
        assert_eq!(back.op.as_str(), name);
    }
}

fn fixarray(len: u8) -> u8 {
    0x90 | len
}

fn wire_with_op(op: &str) -> Vec<u8> {
    let mut buf = vec![fixarray(5)];
    buf.extend(zerompk::to_msgpack_vec(&"tags".to_string()).expect("field"));
    buf.extend(zerompk::to_msgpack_vec(&op.to_string()).expect("op"));
    buf.extend(zerompk::to_msgpack_vec(&Value::Null).expect("value"));
    buf.push(fixarray(0));
    buf.extend(zerompk::to_msgpack_vec(&None::<SqlExpr>).expect("expr"));
    buf
}

#[test]
fn unknown_operator_fails_the_decode_naming_the_operator() {
    let err = zerompk::from_msgpack::<ScanFilter>(&wire_with_op("any_in")).expect_err("unknown");
    let text = err.to_string();
    assert!(text.contains("any_in"), "{text}");
    assert!(text.contains("unknown filter operator"), "{text}");

    let ok: ScanFilter = zerompk::from_msgpack(&wire_with_op("array_overlap")).expect("known");
    assert_eq!(ok.op, FilterOp::ArrayOverlap);
}

#[test]
fn unknown_operator_inside_a_clause_fails_the_whole_set() {
    let mut buf = vec![fixarray(1), fixarray(5)];
    buf.extend(zerompk::to_msgpack_vec(&String::new()).expect("field"));
    buf.extend(zerompk::to_msgpack_vec(&"or".to_string()).expect("op"));
    buf.extend(zerompk::to_msgpack_vec(&Value::Null).expect("value"));
    buf.push(fixarray(1));
    buf.push(fixarray(1));
    buf.extend_from_slice(&wire_with_op("any_in"));
    buf.extend(zerompk::to_msgpack_vec(&None::<SqlExpr>).expect("expr"));
    let err = zerompk::from_msgpack::<Vec<ScanFilter>>(&buf).expect_err("unknown");
    assert!(err.to_string().contains("any_in"), "{err}");
}

#[test]
fn hand_built_wire_matches_the_codec_layout() {
    let filter = ScanFilter {
        field: "tags".into(),
        op: FilterOp::Eq,
        value: Value::Null,
        clauses: Vec::new(),
        expr: None,
    };
    let encoded = zerompk::to_msgpack_vec(&filter).expect("encode");
    assert_eq!(encoded, wire_with_op("eq"));
}

fn crs() -> nodedb_crs::CrsContext<'static> {
    nodedb_crs::CrsContext::builtin_only()
}

fn null_row() -> Value {
    Value::Object(
        [
            ("a".to_string(), Value::Null),
            ("b".to_string(), Value::Integer(5)),
            ("s".to_string(), Value::String("x".into())),
        ]
        .into_iter()
        .collect(),
    )
}

fn on(field: &str, op: FilterOp, value: Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    }
}

fn not(inner: Vec<ScanFilter>) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Not,
        value: Value::Null,
        clauses: vec![inner],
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

fn passes(filter: &ScanFilter) -> bool {
    filter.matches_value(&null_row(), &crs()).unwrap()
}

#[test]
fn expr_filter_rejects_a_null_predicate() {
    let expr = |text: &str| ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(crate::expr_parse::parse_generated_expr(text).unwrap().0),
    };
    for text in [
        "a + 1 > 6",
        "NOT (a + 1 > 6)",
        "m > 6",
        "NOT (m > 6)",
        "a + 0 IN (10, NULL)",
        "b + 0 NOT IN (10, NULL)",
        "a BETWEEN 1 AND 20",
        "s LIKE NULL",
    ] {
        assert!(!passes(&expr(text)), "{text}");
    }
    assert!(passes(&expr("b + 1 > 5")));
    assert!(passes(&expr("(a + 1 > 6) IS NULL")));
    assert!(passes(&expr("a + 1 > 6 OR b = 5")));
}

#[test]
fn null_operand_fails_every_comparison() {
    for op in [
        FilterOp::Eq,
        FilterOp::Ne,
        FilterOp::Gt,
        FilterOp::Gte,
        FilterOp::Lt,
        FilterOp::Lte,
    ] {
        assert!(!passes(&on("a", op, Value::Integer(5))), "a {op:?} 5");
        assert!(!passes(&on("a", op, Value::Null)), "a {op:?} NULL");
        assert!(!passes(&on("b", op, Value::Null)), "b {op:?} NULL");
        assert!(!passes(&on("m", op, Value::Integer(5))), "m {op:?} 5");
    }
    assert!(passes(&on("b", FilterOp::Ne, Value::Integer(4))));
    assert!(passes(&on("a", FilterOp::IsNull, Value::Null)));
    assert!(passes(&on("m", FilterOp::IsNull, Value::Null)));
    assert!(!passes(&on("a", FilterOp::IsNotNull, Value::Null)));
    assert!(!passes(&on(
        "a",
        FilterOp::NotLike,
        Value::String("x%".into())
    )));
}

#[test]
fn in_and_not_in_with_null() {
    let list = |items: Vec<Value>| Value::Array(items);
    let with_null = list(vec![Value::Integer(10), Value::Null]);
    let plain = list(vec![Value::Integer(10), Value::Integer(11)]);
    assert!(!passes(&on("a", FilterOp::In, with_null.clone())));
    assert!(!passes(&on("b", FilterOp::In, with_null.clone())));
    assert!(!passes(&on("a", FilterOp::NotIn, plain.clone())));
    assert!(!passes(&on("b", FilterOp::NotIn, with_null)));
    assert!(passes(&on("b", FilterOp::NotIn, plain)));
    let matched = list(vec![Value::Integer(5), Value::Null]);
    assert!(passes(&on("b", FilterOp::In, matched.clone())));
    assert!(!passes(&on("b", FilterOp::NotIn, matched)));
}

#[test]
fn kleene_not_with_null_and_compound_clauses() {
    // NOT (a = NULL AND b = 1): Unknown AND False = False -> NOT = True.
    let f = not(vec![
        on("a", FilterOp::Eq, Value::Null),
        on("b", FilterOp::Eq, Value::Integer(1)),
    ]);
    assert_eq!(f.eval_truth(&null_row(), &crs()).unwrap(), Truth::True);
    assert!(passes(&f));

    // NOT (a = NULL AND b = 5): Unknown AND True = Unknown -> NOT = Unknown -> False at Edge::Filter.
    let f2 = not(vec![
        on("a", FilterOp::Eq, Value::Null),
        on("b", FilterOp::Eq, Value::Integer(5)),
    ]);
    assert_eq!(f2.eval_truth(&null_row(), &crs()).unwrap(), Truth::Unknown);
    assert!(!passes(&f2));

    // NOT (a = NULL OR b = 5): Unknown OR True = True -> NOT = False.
    let f3 = not(vec![or(vec![
        vec![on("a", FilterOp::Eq, Value::Null)],
        vec![on("b", FilterOp::Eq, Value::Integer(5))],
    ])]);
    assert_eq!(f3.eval_truth(&null_row(), &crs()).unwrap(), Truth::False);
    assert!(!passes(&f3));

    // NOT (b IN (1, NULL)): Unknown -> Unknown -> False at Edge::Filter.
    let f4 = not(vec![on(
        "b",
        FilterOp::In,
        Value::Array(vec![Value::Integer(1), Value::Null]),
    )]);
    assert_eq!(f4.eval_truth(&null_row(), &crs()).unwrap(), Truth::Unknown);
    assert!(!passes(&f4));

    // NOT (m = 5) on absent field `m`: Unknown -> Unknown -> False.
    let f5 = not(vec![on("m", FilterOp::Eq, Value::Integer(5))]);
    assert_eq!(f5.eval_truth(&null_row(), &crs()).unwrap(), Truth::Unknown);
    assert!(!passes(&f5));

    // NOT (a IN ()) with empty IN list: False -> True.
    let f6 = not(vec![on("a", FilterOp::In, Value::Array(vec![]))]);
    assert_eq!(f6.eval_truth(&null_row(), &crs()).unwrap(), Truth::True);
    assert!(passes(&f6));
}

#[test]
fn column_compare_fails_on_null() {
    for op in [
        FilterOp::EqColumn,
        FilterOp::NeColumn,
        FilterOp::GtColumn,
        FilterOp::GteColumn,
        FilterOp::LtColumn,
        FilterOp::LteColumn,
    ] {
        assert!(
            !passes(&on("a", op, Value::String("b".into()))),
            "a {op:?} b"
        );
        assert!(
            !passes(&on("b", op, Value::String("a".into()))),
            "b {op:?} a"
        );
        assert!(
            !passes(&on("a", op, Value::String("a".into()))),
            "a {op:?} a"
        );
    }
    assert!(passes(&on(
        "b",
        FilterOp::EqColumn,
        Value::String("b".into())
    )));
}

#[test]
fn array_predicates_never_match_null() {
    let row = Value::Object(
        [(
            "tags".to_string(),
            Value::Array(vec![Value::Null, Value::Integer(1)]),
        )]
        .into_iter()
        .collect(),
    );
    let check =
        |op: FilterOp, value: Value| on("tags", op, value).matches_value(&row, &crs()).unwrap();
    assert!(!check(FilterOp::ArrayContains, Value::Null));
    assert!(!check(
        FilterOp::ArrayOverlap,
        Value::Array(vec![Value::Null])
    ));
    assert!(!check(
        FilterOp::ArrayContainsAll,
        Value::Array(vec![Value::Null, Value::Integer(1)])
    ));
    assert!(check(FilterOp::ArrayContains, Value::Integer(1)));
}

#[test]
fn expr_filter_is_distinct_from_matches_null() {
    use crate::expr::{BinaryOp, SqlExpr};
    let distinct = |op: BinaryOp, field: &str, value: Value| ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column(field.into())),
            op,
            right: Box::new(SqlExpr::Literal(value)),
        }),
    };
    for (field, value, is_distinct) in [
        ("a", Value::Null, false),
        ("m", Value::Null, false),
        ("a", Value::Integer(5), true),
        ("b", Value::Null, true),
        ("b", Value::Integer(5), false),
        ("b", Value::Integer(4), true),
    ] {
        for (op, want) in [
            (BinaryOp::IsDistinctFrom, is_distinct),
            (BinaryOp::IsNotDistinctFrom, !is_distinct),
        ] {
            let f = distinct(op, field, value.clone());
            assert_eq!(passes(&f), want, "{field} {op:?} {value:?}");
        }
    }
}
