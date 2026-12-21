use super::*;

fn lowered(filter: &MetadataFilter) -> String {
    format!(
        "{:?}",
        metadata_filter_predicate(filter).expect("filter lowers")
    )
}

#[test]
fn malformed_bytes_are_bad_request() {
    for bytes in [&b""[..], &[0xc1][..], &b"{\"Eq\":{}}"[..]] {
        let err = decode_metadata_filter(bytes).expect_err("malformed filter bytes");
        assert!(matches!(err, crate::Error::BadRequest { .. }), "{err:?}");
    }
}

#[test]
fn msgpack_filter_decodes() {
    let filter = MetadataFilter::eq("category", Value::String("ai".into()));
    let bytes = zerompk::to_msgpack_vec(&filter).expect("encode");
    assert_eq!(decode_metadata_filter(&bytes).expect("decode"), filter);
}

#[test]
fn comparison_lowers_to_column_op_literal() {
    let expr = metadata_filter_predicate(&MetadataFilter::Gte {
        field: "Score".into(),
        value: Value::Integer(3),
    })
    .expect("lowers");
    match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            assert!(matches!(*left, SqlExpr::Column { ref name, .. } if name == "Score"));
            assert_eq!(op, BinaryOp::Ge);
            assert!(matches!(*right, SqlExpr::Literal(SqlValue::Int(3))));
        }
        other => panic!("expected a comparison, got {other:?}"),
    }
}

#[test]
fn compound_filters_lower_to_logical_operators() {
    let filter = MetadataFilter::Not(Box::new(MetadataFilter::or(vec![
        MetadataFilter::eq("a", Value::Integer(1)),
        MetadataFilter::NotIn {
            field: "b".into(),
            values: vec![Value::String("x".into())],
        },
    ])));
    let text = lowered(&filter);
    assert!(text.starts_with("UnaryOp { op: Not"), "{text}");
    assert!(text.contains("op: Or"), "{text}");
    assert!(text.contains("negated: true"), "{text}");
}

#[test]
fn empty_and_or_are_true_and_false() {
    assert!(matches!(
        metadata_filter_predicate(&MetadataFilter::and(vec![])).expect("lowers"),
        SqlExpr::Literal(SqlValue::Bool(true))
    ));
    assert!(matches!(
        metadata_filter_predicate(&MetadataFilter::or(vec![])).expect("lowers"),
        SqlExpr::Literal(SqlValue::Bool(false))
    ));
}

#[test]
fn typed_values_lower_to_typed_literals() {
    let price: rust_decimal::Decimal = "12.50".parse().expect("decimal");
    let uid = "550e8400-e29b-41d4-a716-446655440000";
    assert_eq!(
        literal(&Value::Decimal(price)).expect("decimal"),
        SqlValue::Decimal(price)
    );
    assert_eq!(
        literal(&Value::Uuid(uid.into())).expect("uuid"),
        SqlValue::Uuid(uid.into())
    );
    assert_eq!(
        literal(&Value::Array(vec![Value::Integer(1)])).expect("array"),
        SqlValue::Array(vec![SqlValue::Int(1)])
    );
}

#[test]
fn value_without_literal_form_is_bad_request() {
    let filter = MetadataFilter::eq("pattern", Value::Regex("a.*".into()));
    let err = metadata_filter_predicate(&filter).expect_err("a regex has no literal");
    assert!(matches!(err, crate::Error::BadRequest { .. }), "{err:?}");
}
