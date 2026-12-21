use super::*;

fn lit_str(s: &str) -> UpdateValue {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv::Value::String(s.into())).expect("encode");
    UpdateValue::Literal(buf)
}

fn lit_null() -> UpdateValue {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv::Value::Nil).expect("encode");
    UpdateValue::Literal(buf)
}

fn lit_f64(w: f64) -> UpdateValue {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv::Value::F64(w)).expect("encode");
    UpdateValue::Literal(buf)
}

fn lit_int(i: i64) -> UpdateValue {
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &rmpv::Value::Integer(i.into())).expect("encode");
    UpdateValue::Literal(buf)
}

#[test]
fn parse_set_endpoints_and_label() {
    let updates = vec![
        ("_from".to_string(), lit_str("x")),
        ("_to".to_string(), lit_str("y")),
        ("_type".to_string(), lit_str("ROAD")),
        ("other".to_string(), lit_str("z")),
    ];
    let ov = parse_edge_field_overrides(&updates).expect("parse");
    assert_eq!(ov.from, FieldUpdate::Set("x".to_string()));
    assert_eq!(ov.to, FieldUpdate::Set("y".to_string()));
    assert_eq!(ov.label, FieldUpdate::Set("ROAD".to_string()));
    assert_eq!(ov.weight, WeightUpdate::Unchanged);
}

#[test]
fn parse_null_is_cleared_and_absent_is_unchanged() {
    let updates = vec![("_from".to_string(), lit_null())];
    let ov = parse_edge_field_overrides(&updates).expect("parse");
    assert_eq!(ov.from, FieldUpdate::Cleared);
    assert_eq!(ov.to, FieldUpdate::Unchanged);
    assert_eq!(ov.label, FieldUpdate::Unchanged);
    assert_eq!(ov.weight, WeightUpdate::Unchanged);
}

#[test]
fn parse_weight_set_float_and_int() {
    let ov = parse_edge_field_overrides(&[("weight".to_string(), lit_f64(2.5))]).expect("parse");
    assert_eq!(ov.weight, WeightUpdate::Set(2.5));

    let ov = parse_edge_field_overrides(&[("weight".to_string(), lit_int(3))]).expect("parse");
    assert_eq!(ov.weight, WeightUpdate::Set(3.0));
}

#[test]
fn parse_weight_null_or_nonnumeric_is_cleared() {
    let ov = parse_edge_field_overrides(&[("weight".to_string(), lit_null())]).expect("parse");
    assert_eq!(ov.weight, WeightUpdate::Cleared);

    // A non-numeric literal (string) for `weight` clears it.
    let ov =
        parse_edge_field_overrides(&[("weight".to_string(), lit_str("heavy"))]).expect("parse");
    assert_eq!(ov.weight, WeightUpdate::Cleared);
}

#[test]
fn parse_weight_expr_is_rejected() {
    use nodedb_query::expr::SqlExpr;
    let updates = vec![(
        "weight".to_string(),
        UpdateValue::Expr(SqlExpr::Column("other".to_string())),
    )];
    assert!(parse_edge_field_overrides(&updates).is_err());
}

#[test]
fn parse_expr_on_edge_field_is_rejected() {
    use nodedb_query::expr::SqlExpr;
    let updates = vec![(
        "_to".to_string(),
        UpdateValue::Expr(SqlExpr::Column("other".to_string())),
    )];
    assert!(parse_edge_field_overrides(&updates).is_err());
}

#[test]
fn parse_expr_on_non_edge_field_is_ignored() {
    use nodedb_query::expr::SqlExpr;
    let updates = vec![(
        "score".to_string(),
        UpdateValue::Expr(SqlExpr::Column("other".to_string())),
    )];
    let ov = parse_edge_field_overrides(&updates).expect("parse");
    assert_eq!(ov.from, FieldUpdate::Unchanged);
}
