use super::*;
use nodedb_query::expr::{BinaryOp, SqlExpr};

#[test]
fn literal_and_expression_round_trip() {
    let updates = vec![
        (
            "label".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&nodedb_types::Value::String("x".into()))
                    .expect("encode literal"),
            ),
        ),
        (
            "v".to_string(),
            UpdateValue::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("v".to_string())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
            }),
        ),
    ];
    let encoded = encode_columnar_dml_updates(&updates).expect("encode");
    let decoded = decode_columnar_dml_updates(&encoded).expect("decode");
    assert_eq!(decoded, updates);
}

#[test]
fn undecodable_value_is_an_error() {
    let err = decode_columnar_dml_updates(&[("v".to_string(), vec![0xc1])])
        .expect_err("0xc1 is not a MessagePack value");
    assert!(matches!(err, crate::Error::Serialization { .. }), "{err:?}");
}
