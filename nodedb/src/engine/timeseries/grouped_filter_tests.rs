use super::*;

#[test]
fn kleene_not_excludes_null_float_rows() {
    let schema = vec![("v".to_string(), ColumnType::Float64)];
    let col = ColumnData::Float64(vec![10.0, f64::NAN, 5.0]);
    let cols = vec![Some(&col)];
    let sym = |_: usize| None;
    let not_eq_5 = ScanFilter {
        field: String::new(),
        op: FilterOp::Not,
        value: Value::Null,
        clauses: vec![vec![ScanFilter {
            field: "v".into(),
            op: FilterOp::Eq,
            value: Value::Float(5.0),
            clauses: Vec::new(),
            expr: None,
        }]],
        expr: None,
    };
    let mask = eval_filters_to_bitmask(&[not_eq_5], &schema, &cols, &sym, 3).unwrap();
    assert_eq!(mask[0] & 0b111, 0b001);
}

#[test]
fn rls_fail_closed_hides_rows_and_skips_where_errors() {
    let schema = vec![("v".to_string(), ColumnType::Float64)];
    let col = ColumnData::Float64(vec![1.0, 2.0]);
    let cols = vec![Some(&col)];
    let sym = |_: usize| None;

    let hide_all_rls = ScanFilter {
        field: "v".into(),
        op: FilterOp::Gt,
        value: Value::Float(100.0),
        clauses: Vec::new(),
        expr: None,
    };
    let invalid_where = ScanFilter {
        field: "missing_col".into(),
        op: FilterOp::Eq,
        value: Value::Float(1.0),
        clauses: Vec::new(),
        expr: None,
    };

    let mask = eval_rls_then_where_bitmask(
        &[hide_all_rls],
        std::slice::from_ref(&invalid_where),
        &schema,
        &cols,
        &sym,
        2,
    )
    .expect("hidden rows must not evaluate WHERE");
    assert_eq!(mask[0] & 0b11, 0);

    let err_rls = ScanFilter {
        field: "missing_rls_col".into(),
        op: FilterOp::Eq,
        value: Value::Float(1.0),
        clauses: Vec::new(),
        expr: None,
    };
    let mask_err = eval_rls_then_where_bitmask(
        &[err_rls],
        std::slice::from_ref(&invalid_where),
        &schema,
        &cols,
        &sym,
        2,
    )
    .expect("failing RLS predicate must fail closed");
    assert_eq!(mask_err[0] & 0b11, 0);

    let admit_one_rls = ScanFilter {
        field: "v".into(),
        op: FilterOp::Eq,
        value: Value::Float(1.0),
        clauses: Vec::new(),
        expr: None,
    };
    let err =
        eval_rls_then_where_bitmask(&[admit_one_rls], &[invalid_where], &schema, &cols, &sym, 2);
    assert!(err.is_err(), "visible batch must surface WHERE errors");
}

#[test]
fn unlowerable_rls_predicate_errors_and_skips_where() {
    let schema = vec![("v".to_string(), ColumnType::Float64)];
    let col = ColumnData::Float64(vec![1.0, 2.0]);
    let cols = vec![Some(&col)];
    let sym = |_: usize| None;

    let like_rls = ScanFilter {
        field: "v".into(),
        op: FilterOp::Like,
        value: Value::String("1%".into()),
        clauses: Vec::new(),
        expr: None,
    };
    let invalid_where = ScanFilter {
        field: "missing_col".into(),
        op: FilterOp::Eq,
        value: Value::Float(1.0),
        clauses: Vec::new(),
        expr: None,
    };

    let err = eval_rls_then_where_bitmask(&[like_rls], &[invalid_where], &schema, &cols, &sym, 2)
        .expect_err("unlowerable RLS predicate must fail closed with error");
    assert_ne!(err.field, "missing_col");
}
