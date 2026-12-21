use super::*;
use nodedb_types::Value;

#[test]
fn native_computation_preserves_typed_source_and_result() {
    let decimal = Value::Decimal("9007199254740993.0001".parse().expect("decimal"));
    let doc = Value::Object(
        [
            ("amount".into(), decimal.clone()),
            (
                "uuid".into(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "nested".into(),
                Value::Array(vec![Value::Bytes(vec![0, 255])]),
            ),
        ]
        .into_iter()
        .collect(),
    );
    let body = zerompk::to_msgpack_vec(&doc).expect("native body");
    let computed = zerompk::to_msgpack_vec(&vec![ComputedColumn {
        alias: "copy".into(),
        expr: nodedb_query::SqlExpr::Column("amount".into()),
    }])
    .expect("computed columns");
    let rows = apply_windows_and_computed(
        vec![body],
        &[],
        &computed,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("computed rows");
    let row =
        crate::data::executor::doc_format::decode_document_value(&rows[0]).expect("native row");
    for (name, value) in doc.as_object().expect("source") {
        assert_eq!(row.get(name), Some(value));
    }
    assert_eq!(row.get("copy"), Some(&decimal));
}

/// The value of `alias` after `expr` evaluates over `doc`.
fn computed(doc: Value, alias: &str, expr: nodedb_query::SqlExpr) -> Option<Value> {
    let body = zerompk::to_msgpack_vec(&doc).expect("body");
    let computed = zerompk::to_msgpack_vec(&vec![ComputedColumn {
        alias: alias.into(),
        expr,
    }])
    .expect("computed columns");
    let rows = apply_windows_and_computed(
        vec![body],
        &[],
        &computed,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("computed rows");
    let row = crate::data::executor::doc_format::decode_document_value(&rows[0]).expect("row");
    row.get(alias).cloned()
}

/// An alias that names a stored column takes the entry's value. A value
/// under an internal key is the entry's own, computed below.
#[test]
fn only_an_internal_key_keeps_its_value() {
    let doc = |key: &str| {
        Value::Object(
            [
                (key.to_string(), Value::String("stored".into())),
                ("qty".to_string(), Value::Integer(2)),
            ]
            .into_iter()
            .collect(),
        )
    };
    let qty = nodedb_query::SqlExpr::Column("qty".into());
    assert_eq!(
        computed(doc("k"), "k", qty.clone()),
        Some(Value::Integer(2))
    );
    assert_eq!(
        computed(doc("\u{0}0:k"), "\u{0}0:k", qty),
        Some(Value::String("stored".into()))
    );
}
