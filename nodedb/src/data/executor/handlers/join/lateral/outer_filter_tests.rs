use super::*;
use nodedb_query::working_field::lateral_outer_name;

fn outer_row(fields: &[(&str, Value)]) -> OuterRow {
    let fields = fields
        .iter()
        .map(|(key, value)| (key.to_string(), value.clone()))
        .collect();
    OuterRow {
        body: zerompk::to_msgpack_vec(&Value::Object(fields)).expect("encode outer row"),
        envelope_id: None,
    }
}

fn marked(qualified: &str) -> String {
    lateral_outer_name(qualified)
}

fn column_filter(field: &str, op: FilterOp, column: &str) -> ScanFilter {
    ScanFilter {
        field: field.to_string(),
        op,
        value: Value::String(column.to_string()),
        clauses: Vec::new(),
        expr: None,
    }
}

#[test]
fn an_outer_operand_binds_on_either_side() {
    let outer = outer_row(&[("k", Value::Integer(4))]);
    let right = bind_outer_values(
        vec![column_filter("t.v", FilterOp::GtColumn, &marked("t.k"))],
        &outer,
        "t",
    )
    .expect("bind");
    assert_eq!(right[0].field, "v");
    assert!(matches!(right[0].op, FilterOp::Gt));
    assert_eq!(right[0].value, Value::Integer(4));
    let left = bind_outer_values(
        vec![column_filter(&marked("t.k"), FilterOp::GtColumn, "t.v")],
        &outer,
        "t",
    )
    .expect("bind");
    assert_eq!(left[0].field, "v");
    assert!(matches!(left[0].op, FilterOp::Lt));
    assert_eq!(left[0].value, Value::Integer(4));
}

/// The inner relation shares the outer relation's name `t`. Its columns
/// carry the plain qualifier, so they stay inner.
#[test]
fn an_inner_comparison_named_like_the_outer_relation_stays_inner() {
    let outer = outer_row(&[("v", Value::Integer(1)), ("k", Value::Integer(2))]);
    let bound = bind_outer_values(
        vec![column_filter("t.v", FilterOp::EqColumn, "t.k")],
        &outer,
        "t",
    )
    .expect("bind");
    assert_eq!(bound[0].field, "v");
    assert!(matches!(bound[0].op, FilterOp::EqColumn));
    assert_eq!(bound[0].value, Value::String("k".into()));
}

#[test]
fn an_outer_only_comparison_is_a_constant() {
    let outer = outer_row(&[("k", Value::Integer(4))]);
    let filter = ScanFilter {
        field: marked("t.k"),
        op: FilterOp::Gt,
        value: Value::Integer(1),
        clauses: Vec::new(),
        expr: None,
    };
    let bound = bind_outer_values(vec![filter], &outer, "t").expect("bind");
    assert!(matches!(bound[0].op, FilterOp::MatchAll));
}

#[test]
fn a_null_outer_operand_keeps_no_row() {
    let outer = outer_row(&[("k", Value::Null)]);
    let bound = bind_outer_values(
        vec![column_filter("v", FilterOp::EqColumn, &marked("t.k"))],
        &outer,
        "t",
    )
    .expect("bind");
    assert_eq!(
        bound[0].expr,
        Some(SqlExpr::Literal(Value::Bool(false))),
        "{bound:?}"
    );
}
