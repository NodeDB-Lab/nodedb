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
fn a_null_outer_operand_is_unknown_under_a_negation_too() {
    let outer = outer_row(&[("k", Value::Null)]);
    let bound = bind_outer_values(
        vec![
            column_filter("v", FilterOp::EqColumn, &marked("t.k")),
            ScanFilter {
                field: String::new(),
                op: FilterOp::Not,
                value: Value::Null,
                clauses: vec![vec![column_filter("v", FilterOp::EqColumn, &marked("t.k"))]],
                expr: None,
            },
        ],
        &outer,
        "t",
    )
    .expect("bind");
    let row = Value::Object([("v".to_string(), Value::Integer(1))].into_iter().collect());
    for filter in &bound {
        assert_eq!(
            filter.eval_truth(&row, &builtin_crs()).expect("truth"),
            Truth::Unknown,
            "{filter:?}"
        );
    }
}
