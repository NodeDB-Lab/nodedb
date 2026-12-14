// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::json;

fn crs() -> nodedb_crs::CrsContext<'static> {
    nodedb_crs::CrsContext::builtin_only()
}

fn encode(v: &serde_json::Value) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(v).expect("encode")
}

fn filter(field: &str, op: &str, value: nodedb_types::Value) -> ScanFilter {
    ScanFilter {
        field: field.into(),
        op: FilterOp::parse(op).expect(op),
        value,
        clauses: vec![],
        expr: None,
    }
}

fn not(inner: Vec<ScanFilter>) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Not,
        value: nodedb_types::Value::Null,
        clauses: vec![inner],
        expr: None,
    }
}

fn or(clauses: Vec<Vec<ScanFilter>>) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: nodedb_types::Value::Null,
        clauses,
        expr: None,
    }
}

#[test]
fn eq_integer() {
    let doc = encode(&json!({"age": 25}));
    assert!(
        filter("age", "eq", nodedb_types::Value::Integer(25))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("age", "eq", nodedb_types::Value::Integer(30))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn instant_cell_compares_by_micros() {
    use nodedb_types::{InstantKind, NdbDateTime, Value};
    const MICROS: i64 = 1_583_402_400_000_000;
    let mut doc = Vec::new();
    crate::msgpack_scan::write_map_header(&mut doc, 1);
    crate::msgpack_scan::write_kv_instant(&mut doc, "ts", InstantKind::Naive, MICROS);

    let same = Value::NaiveDateTime(NdbDateTime::from_micros(MICROS));
    let later = Value::NaiveDateTime(NdbDateTime::from_micros(MICROS + 1));
    assert!(
        filter("ts", "eq", same.clone())
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("ts", "eq", later.clone())
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("ts", "lt", later)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("ts", "gte", same)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("ts", "eq", Value::String("2020-03-05T10:00:00Z".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("ts", "gt", Value::String("2020-03-05 09:00:00".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    let idx = FieldIndex::build(&doc, 0).unwrap_or_else(FieldIndex::empty);
    assert!(
        filter(
            "ts",
            "eq",
            Value::NaiveDateTime(NdbDateTime::from_micros(MICROS))
        )
        .matches_binary_indexed(&doc, &idx, &crs())
        .unwrap()
    );
}

#[test]
fn eq_coerces_string_to_integer() {
    let doc = encode(&json!({"age": 25}));
    assert!(
        filter("age", "eq", nodedb_types::Value::String("25".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn gt_coerces_string_to_integer() {
    let doc = encode(&json!({"score": "90"}));
    assert!(
        filter("score", "gt", nodedb_types::Value::Integer(80))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn eq_string() {
    let doc = encode(&json!({"name": "alice"}));
    assert!(
        filter("name", "eq", nodedb_types::Value::String("alice".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn eq_coercion_int_vs_string() {
    let doc = encode(&json!({"age": 25}));
    assert!(
        filter("age", "eq", nodedb_types::Value::String("25".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn eq_coercion_string_vs_int() {
    let doc = encode(&json!({"score": "90"}));
    assert!(
        filter("score", "eq", nodedb_types::Value::Integer(90))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn ne() {
    let doc = encode(&json!({"x": 1}));
    assert!(
        filter("x", "ne", nodedb_types::Value::Integer(2))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("x", "ne", nodedb_types::Value::Integer(1))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn gt_lt() {
    let doc = encode(&json!({"v": 10}));
    assert!(
        filter("v", "gt", nodedb_types::Value::Integer(5))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("v", "gt", nodedb_types::Value::Integer(15))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("v", "lt", nodedb_types::Value::Integer(15))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("v", "lt", nodedb_types::Value::Integer(5))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn gte_lte() {
    let doc = encode(&json!({"v": 10}));
    assert!(
        filter("v", "gte", nodedb_types::Value::Integer(10))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("v", "gte", nodedb_types::Value::Integer(5))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("v", "gte", nodedb_types::Value::Integer(15))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("v", "lte", nodedb_types::Value::Integer(10))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn is_null_not_null() {
    let doc = encode(&json!({"a": null, "b": 1}));
    assert!(
        filter("a", "is_null", nodedb_types::Value::Null)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("b", "is_null", nodedb_types::Value::Null)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("b", "is_not_null", nodedb_types::Value::Null)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn missing_field_is_null() {
    let doc = encode(&json!({"x": 1}));
    assert!(
        filter("missing", "is_null", nodedb_types::Value::Null)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn contains_str() {
    let doc = encode(&json!({"msg": "hello world"}));
    assert!(
        filter(
            "msg",
            "contains",
            nodedb_types::Value::String("world".into())
        )
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn like_ilike() {
    let doc = encode(&json!({"name": "Alice"}));
    assert!(
        filter("name", "like", nodedb_types::Value::String("Ali%".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("name", "like", nodedb_types::Value::String("ali%".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("name", "ilike", nodedb_types::Value::String("ali%".into()))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter(
            "name",
            "not_like",
            nodedb_types::Value::String("Bob%".into())
        )
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn in_not_in() {
    let doc = encode(&json!({"status": "active"}));
    let vals = nodedb_types::Value::Array(vec![
        nodedb_types::Value::String("active".into()),
        nodedb_types::Value::String("pending".into()),
    ]);
    assert!(
        ScanFilter {
            field: "status".into(),
            op: FilterOp::In,
            value: vals.clone(),
            clauses: vec![],
            expr: None
        }
        .matches_binary(&doc, &crs())
        .unwrap()
    );

    let doc2 = encode(&json!({"status": "deleted"}));
    assert!(
        ScanFilter {
            field: "status".into(),
            op: FilterOp::NotIn,
            value: vals,
            clauses: vec![],
            expr: None
        }
        .matches_binary(&doc2, &crs())
        .unwrap()
    );
}

#[test]
fn array_contains() {
    let doc = encode(&json!({"tags": ["rust", "db", "fast"]}));
    assert!(
        filter(
            "tags",
            "array_contains",
            nodedb_types::Value::String("rust".into())
        )
        .matches_binary(&doc, &crs())
        .unwrap()
    );
    assert!(
        !filter(
            "tags",
            "array_contains",
            nodedb_types::Value::String("slow".into())
        )
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn array_contains_all() {
    let doc = encode(&json!({"tags": ["a", "b", "c"]}));
    let needles = nodedb_types::Value::Array(vec![
        nodedb_types::Value::String("a".into()),
        nodedb_types::Value::String("c".into()),
    ]);
    assert!(
        ScanFilter {
            field: "tags".into(),
            op: FilterOp::ArrayContainsAll,
            value: needles,
            clauses: vec![],
            expr: None
        }
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn array_overlap() {
    let doc = encode(&json!({"tags": ["x", "y"]}));
    let needles = nodedb_types::Value::Array(vec![
        nodedb_types::Value::String("y".into()),
        nodedb_types::Value::String("z".into()),
    ]);
    assert!(
        ScanFilter {
            field: "tags".into(),
            op: FilterOp::ArrayOverlap,
            value: needles,
            clauses: vec![],
            expr: None
        }
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn or_clauses() {
    let doc = encode(&json!({"x": 5}));
    let f = or(vec![
        vec![filter("x", "eq", nodedb_types::Value::Integer(10))],
        vec![filter("x", "eq", nodedb_types::Value::Integer(5))],
    ]);
    assert!(f.matches_binary(&doc, &crs()).unwrap());
}

#[test]
fn match_all() {
    let doc = encode(&json!({"any": "thing"}));
    assert!(
        filter("", "match_all", nodedb_types::Value::Null)
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn float_comparison() {
    let doc = encode(&json!({"temp": 36.6}));
    assert!(
        filter("temp", "gt", nodedb_types::Value::Float(30.0))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        filter("temp", "lt", nodedb_types::Value::Float(40.0))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn bool_eq() {
    let doc = encode(&json!({"active": true}));
    assert!(
        filter("active", "eq", nodedb_types::Value::Bool(true))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
    assert!(
        !filter("active", "eq", nodedb_types::Value::Bool(false))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn gt_coercion_string_field() {
    let doc = encode(&json!({"score": "90"}));
    assert!(
        filter("score", "gt", nodedb_types::Value::Integer(80))
            .matches_binary(&doc, &crs())
            .unwrap()
    );
}

#[test]
fn timestamp_upper_bound_matches() {
    let doc = encode(&json!({"t": "2026-07-02T13:00:00.000000Z"}));
    let at = |text: &str| {
        nodedb_types::Value::NaiveDateTime(nodedb_types::NdbDateTime::parse(text).expect("instant"))
    };
    for (op, bound) in [
        ("lte", "2026-07-02 14:00:00"),
        ("lt", "2026-07-02 14:00:00"),
        ("gte", "2026-07-02 12:00:00"),
        ("eq", "2026-07-02 13:00:00"),
    ] {
        assert!(
            filter("t", op, at(bound))
                .matches_binary(&doc, &crs())
                .unwrap(),
            "t {op} {bound}"
        );
    }
    assert!(
        !filter(
            "t",
            "eq",
            nodedb_types::Value::String("2026-07-02 13:00:00".into())
        )
        .matches_binary(&doc, &crs())
        .unwrap()
    );
}

#[test]
fn null_field_fails_every_comparison() {
    let doc = encode(&json!({"a": null, "b": 5, "n": 7}));
    let idx = FieldIndex::build(&doc, 0).unwrap();
    let rejected = [
        filter("a", "eq", nodedb_types::Value::Integer(5)),
        filter("a", "ne", nodedb_types::Value::Integer(5)),
        filter("a", "gt", nodedb_types::Value::Integer(5)),
        filter("a", "lte", nodedb_types::Value::Integer(5)),
        filter("a", "eq", nodedb_types::Value::Null),
        filter("b", "ne", nodedb_types::Value::Null),
        filter("a", "not_like", nodedb_types::Value::String("x%".into())),
        filter("n", "not_like", nodedb_types::Value::String("x%".into())),
        filter("a", "ne_col", nodedb_types::Value::String("b".into())),
        filter("a", "eq_col", nodedb_types::Value::String("a".into())),
        filter(
            "a",
            "not_in",
            nodedb_types::Value::Array(vec![nodedb_types::Value::Integer(1)]),
        ),
        filter(
            "b",
            "not_in",
            nodedb_types::Value::Array(vec![
                nodedb_types::Value::Integer(1),
                nodedb_types::Value::Null,
            ]),
        ),
        filter(
            "a",
            "in",
            nodedb_types::Value::Array(vec![nodedb_types::Value::Null]),
        ),
    ];
    for f in &rejected {
        assert!(
            !f.matches_binary(&doc, &crs()).unwrap(),
            "{} {:?}",
            f.field,
            f.op
        );
        assert!(
            !f.matches_binary_indexed(&doc, &idx, &crs()).unwrap(),
            "{} {:?}",
            f.field,
            f.op
        );
    }
    let accepted = [
        filter("b", "ne", nodedb_types::Value::Integer(4)),
        filter("a", "is_null", nodedb_types::Value::Null),
        filter(
            "b",
            "not_in",
            nodedb_types::Value::Array(vec![nodedb_types::Value::Integer(1)]),
        ),
    ];
    for f in &accepted {
        assert!(
            f.matches_binary(&doc, &crs()).unwrap(),
            "{} {:?}",
            f.field,
            f.op
        );
    }
}

#[test]
fn indexed_matches_same_as_sequential() {
    let doc = encode(&json!({"a": 1, "b": "hello", "c": true, "d": null}));
    let idx = FieldIndex::build(&doc, 0).unwrap();

    let filters = vec![
        filter("a", "eq", nodedb_types::Value::Integer(1)),
        filter("b", "contains", nodedb_types::Value::String("ell".into())),
        filter("c", "eq", nodedb_types::Value::Bool(true)),
        filter("d", "is_null", nodedb_types::Value::Null),
        filter("missing", "is_null", nodedb_types::Value::Null),
    ];

    for f in &filters {
        assert_eq!(
            f.matches_binary(&doc, &crs()).unwrap(),
            f.matches_binary_indexed(&doc, &idx, &crs()).unwrap(),
            "mismatch for field={} op={:?}",
            f.field,
            f.op
        );
    }
}

#[test]
fn expr_filter_is_distinct_from_on_binary() {
    use crate::expr::{BinaryOp, SqlExpr};
    let doc = encode(&json!({"a": null, "b": 5}));
    let idx = FieldIndex::build(&doc, 0).unwrap();
    let distinct = |op: BinaryOp, field: &str, value: nodedb_types::Value| ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: vec![],
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column(field.into())),
            op,
            right: Box::new(SqlExpr::Literal(value)),
        }),
    };
    for (field, value, is_distinct) in [
        ("a", nodedb_types::Value::Null, false),
        ("missing", nodedb_types::Value::Null, false),
        ("a", nodedb_types::Value::Integer(5), true),
        ("b", nodedb_types::Value::Null, true),
        ("b", nodedb_types::Value::Integer(5), false),
    ] {
        for (op, want) in [
            (BinaryOp::IsDistinctFrom, is_distinct),
            (BinaryOp::IsNotDistinctFrom, !is_distinct),
        ] {
            let f = distinct(op, field, value.clone());
            assert_eq!(
                f.matches_binary(&doc, &crs()).unwrap(),
                want,
                "{field} {op:?} {value:?}"
            );
            assert_eq!(
                f.matches_binary_indexed(&doc, &idx, &crs()).unwrap(),
                want,
                "{field} {op:?} {value:?} indexed"
            );
        }
    }
}

#[test]
fn binary_3vl_parity_with_value_evaluator() {
    use nodedb_types::Value as V;
    let val_doc = V::Object(
        [("a".to_string(), V::Null), ("b".to_string(), V::Integer(5))]
            .into_iter()
            .collect(),
    );
    let bin_doc = encode(&json!({"a": null, "b": 5}));
    let idx = FieldIndex::build(&bin_doc, 0).unwrap();

    let cases = [
        not(vec![
            filter("a", "eq", V::Null),
            filter("b", "eq", V::Integer(1)),
        ]),
        not(vec![
            filter("a", "eq", V::Null),
            filter("b", "eq", V::Integer(5)),
        ]),
        not(vec![or(vec![
            vec![filter("a", "eq", V::Null)],
            vec![filter("b", "eq", V::Integer(5))],
        ])]),
        not(vec![filter(
            "b",
            "in",
            V::Array(vec![V::Integer(1), V::Null]),
        )]),
        not(vec![filter("missing", "eq", V::Integer(1))]),
        not(vec![filter("missing", "in", V::Array(vec![]))]),
    ];

    for f in &cases {
        let vt = f.eval_truth(&val_doc, &crs()).unwrap();
        assert_eq!(vt, f.eval_binary_truth(&bin_doc, &crs()).unwrap());
        assert_eq!(
            vt,
            f.eval_binary_truth_indexed(&bin_doc, &idx, &crs()).unwrap()
        );
        assert_eq!(
            f.matches_value(&val_doc, &crs()).unwrap(),
            f.matches_binary(&bin_doc, &crs()).unwrap()
        );
        assert_eq!(
            f.matches_value(&val_doc, &crs()).unwrap(),
            f.matches_binary_indexed(&bin_doc, &idx, &crs()).unwrap()
        );
    }
}

#[test]
fn rls_then_where_binary_gates_errors_to_visible_rows() {
    use crate::expr::{BinaryOp, SqlExpr};
    let div_zero = ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: vec![],
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::Column("val".into())),
            }),
            op: BinaryOp::Eq,
            right: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
        }),
    };
    let rls_alice = [filter(
        "owner",
        "eq",
        nodedb_types::Value::String("alice".into()),
    )];
    let where_div = [div_zero.clone()];

    // Hidden by RLS (false), unknown RLS (null owner), and erroring RLS: all return Ok(false).
    for hidden_doc in [
        encode(&json!({"owner": "bob", "val": 0})),
        encode(&json!({"owner": null, "val": 0})),
        encode(&json!({"val": 0})),
    ] {
        let idx = FieldIndex::build(&hidden_doc, 0).unwrap();
        assert!(
            !ScanFilter::rls_then_where_binary(&rls_alice, &where_div, &hidden_doc, &crs())
                .unwrap()
        );
        assert!(
            !ScanFilter::rls_then_where_binary_indexed(
                &rls_alice,
                &where_div,
                &hidden_doc,
                &idx,
                &crs(),
            )
            .unwrap()
        );
    }

    // Erroring RLS policy itself fails closed without touching WHERE.
    let erroring_rls = [div_zero];
    let zero_doc = encode(&json!({"owner": "alice", "val": 0}));
    let zero_idx = FieldIndex::build(&zero_doc, 0).unwrap();
    assert!(
        !ScanFilter::rls_then_where_binary(&erroring_rls, &where_div, &zero_doc, &crs()).unwrap()
    );
    assert!(
        !ScanFilter::rls_then_where_binary_indexed(
            &erroring_rls,
            &where_div,
            &zero_doc,
            &zero_idx,
            &crs(),
        )
        .unwrap()
    );

    // Visible by RLS (owner == "alice"): WHERE error propagates cleanly.
    assert!(matches!(
        ScanFilter::rls_then_where_binary(&rls_alice, &where_div, &zero_doc, &crs()),
        Err(EvalError::DivisionByZero)
    ));
    assert!(matches!(
        ScanFilter::rls_then_where_binary_indexed(
            &rls_alice,
            &where_div,
            &zero_doc,
            &zero_idx,
            &crs()
        ),
        Err(EvalError::DivisionByZero)
    ));

    // Visible with non-zero val returns Ok(true).
    let one_doc = encode(&json!({"owner": "alice", "val": 1}));
    let one_idx = FieldIndex::build(&one_doc, 0).unwrap();
    assert!(ScanFilter::rls_then_where_binary(&rls_alice, &where_div, &one_doc, &crs()).unwrap());
    assert!(
        ScanFilter::rls_then_where_binary_indexed(
            &rls_alice,
            &where_div,
            &one_doc,
            &one_idx,
            &crs()
        )
        .unwrap()
    );
}

#[test]
fn non_scalar_fields_match_value_evaluator() {
    use nodedb_types::Value as V;
    use nodedb_types::geometry::{Geometry, SridGeometry};

    let arr = V::Array(vec![V::Integer(1), V::Integer(2)]);
    let arr_hi = V::Array(vec![V::Integer(1), V::Integer(3)]);
    let bytes = V::Bytes(vec![0x01, 0x02]);
    let bytes_hi = V::Bytes(vec![0x01, 0x03]);
    let obj = V::Object([("k".to_string(), V::Integer(1))].into_iter().collect());
    let obj_other = V::Object([("k".to_string(), V::Integer(2))].into_iter().collect());
    let geom = V::Geometry(SridGeometry::wgs84(Geometry::point(1.0, 2.0)));
    let geom_other = V::Geometry(SridGeometry::wgs84(Geometry::point(3.0, 4.0)));

    let val_doc = V::Object(
        [
            ("arr".to_string(), arr.clone()),
            ("arr_same".to_string(), arr.clone()),
            ("arr_hi".to_string(), arr_hi.clone()),
            ("bytes".to_string(), bytes.clone()),
            ("bytes_same".to_string(), bytes.clone()),
            ("bytes_hi".to_string(), bytes_hi.clone()),
            ("obj".to_string(), obj.clone()),
            ("obj_same".to_string(), obj.clone()),
            ("geom".to_string(), geom.clone()),
            ("geom_same".to_string(), geom.clone()),
            (
                "nested_arr".to_string(),
                V::Array(vec![arr.clone(), V::Array(vec![V::Integer(9)])]),
            ),
            (
                "nested_bytes".to_string(),
                V::Array(vec![bytes.clone(), V::Bytes(vec![0x09])]),
            ),
            ("nested_obj".to_string(), V::Array(vec![obj.clone()])),
            ("nested_geom".to_string(), V::Array(vec![geom.clone()])),
        ]
        .into_iter()
        .collect(),
    );
    let bin_doc = nodedb_types::value_to_msgpack(&val_doc).expect("encode");
    let idx = FieldIndex::build(&bin_doc, 0).expect("index");

    let cases = [
        // Array
        (filter("arr", "eq", arr.clone()), true),
        (filter("arr", "eq", arr_hi.clone()), false),
        (filter("arr", "ne", arr_hi.clone()), true),
        (filter("arr", "ne", arr.clone()), false),
        (filter("arr", "lt", arr_hi.clone()), true),
        (filter("arr_hi", "lt", arr.clone()), false),
        (
            filter("arr", "in", V::Array(vec![arr_hi.clone(), arr.clone()])),
            true,
        ),
        (
            filter("arr", "not_in", V::Array(vec![arr_hi.clone()])),
            true,
        ),
        (
            filter("arr", "not_in", V::Array(vec![arr.clone()])),
            false,
        ),
        (
            filter("arr", "eq_col", V::String("arr_same".into())),
            true,
        ),
        (filter("arr", "eq_col", V::String("arr_hi".into())), false),
        (filter("nested_arr", "array_contains", arr.clone()), true),
        (filter("nested_arr", "array_contains", arr_hi.clone()), false),
        // Bytes
        (filter("bytes", "eq", bytes.clone()), true),
        (filter("bytes", "eq", bytes_hi.clone()), false),
        (filter("bytes", "ne", bytes_hi.clone()), true),
        (filter("bytes", "ne", bytes.clone()), false),
        (filter("bytes", "lt", bytes_hi.clone()), true),
        (
            filter("bytes", "in", V::Array(vec![bytes.clone()])),
            true,
        ),
        (
            filter("bytes", "not_in", V::Array(vec![bytes_hi.clone()])),
            true,
        ),
        (
            filter("bytes", "eq_col", V::String("bytes_same".into())),
            true,
        ),
        (
            filter("bytes", "eq_col", V::String("bytes_hi".into())),
            false,
        ),
        (
            filter("nested_bytes", "array_contains", bytes.clone()),
            true,
        ),
        (
            filter("nested_bytes", "array_contains", bytes_hi.clone()),
            false,
        ),
        // Object (unordered under SQL semantics -> Unknown -> false)
        (filter("obj", "eq", obj.clone()), false),
        (filter("obj", "ne", obj_other.clone()), false),
        (filter("obj", "lt", obj_other.clone()), false),
        (filter("obj", "in", V::Array(vec![obj.clone()])), false),
        (
            filter("obj", "not_in", V::Array(vec![obj_other.clone()])),
            false,
        ),
        (
            filter("obj", "eq_col", V::String("obj_same".into())),
            false,
        ),
        (filter("nested_obj", "array_contains", obj), false),
        // Geometry (unordered under SQL semantics -> Unknown -> false)
        (filter("geom", "eq", geom.clone()), false),
        (filter("geom", "ne", geom_other.clone()), false),
        (filter("geom", "lt", geom_other.clone()), false),
        (filter("geom", "in", V::Array(vec![geom.clone()])), false),
        (
            filter("geom", "not_in", V::Array(vec![geom_other])),
            false,
        ),
        (
            filter("geom", "eq_col", V::String("geom_same".into())),
            false,
        ),
        (filter("nested_geom", "array_contains", geom), false),
    ];

    for (f, expected) in &cases {
        let vt = f.eval_truth(&val_doc, &crs()).unwrap();
        assert_eq!(
            vt,
            f.eval_binary_truth(&bin_doc, &crs()).unwrap(),
            "eval_binary_truth mismatch for {} {:?}",
            f.field,
            f.op
        );
        assert_eq!(
            vt,
            f.eval_binary_truth_indexed(&bin_doc, &idx, &crs()).unwrap(),
            "eval_binary_truth_indexed mismatch for {} {:?}",
            f.field,
            f.op
        );
        assert_eq!(
            f.matches_value(&val_doc, &crs()).unwrap(),
            *expected,
            "matches_value mismatch for {} {:?}",
            f.field,
            f.op
        );
        assert_eq!(
            f.matches_binary(&bin_doc, &crs()).unwrap(),
            *expected,
            "matches_binary mismatch for {} {:?}",
            f.field,
            f.op
        );
        assert_eq!(
            f.matches_binary_indexed(&bin_doc, &idx, &crs()).unwrap(),
            *expected,
            "matches_binary_indexed mismatch for {} {:?}",
            f.field,
            f.op
        );
    }
}
