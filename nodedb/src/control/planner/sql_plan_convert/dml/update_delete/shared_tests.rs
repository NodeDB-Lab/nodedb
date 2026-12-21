use super::*;

#[test]
fn delete_effective_filter_never_empty_for_non_empty_keys() {
    let keys = vec![
        SqlValue::String("a".to_string()),
        SqlValue::String("b".to_string()),
    ];
    let bytes = delete_effective_filter(&[], &keys).expect("synthesize filter");
    assert!(!bytes.is_empty());
    let decoded: Vec<crate::bridge::scan_filter::ScanFilter> =
        zerompk::from_msgpack(&bytes).expect("decode filters");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].op, crate::bridge::scan_filter::FilterOp::In);
}

#[test]
fn filters_match_only_null_pk_distinguishes_pk_null_from_other_predicates() {
    let eq_null = vec![Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "id".into(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(SqlExpr::Literal(SqlValue::Null)),
        }),
    }];
    assert!(filters_match_only_null_pk(&eq_null, "id"));
    assert!(!filters_match_only_null_pk(&[], "id"));

    let non_pk = vec![Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "title".into(),
            }),
            op: BinaryOp::Eq,
            right: Box::new(SqlExpr::Literal(SqlValue::String("t1".into()))),
        }),
    }];
    assert!(!filters_match_only_null_pk(&non_pk, "id"));
}
