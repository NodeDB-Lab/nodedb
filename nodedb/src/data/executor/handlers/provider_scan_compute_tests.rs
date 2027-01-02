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

/// Two relations, one inside the other, can have a column with one key. The
/// outer one takes its own value.
#[test]
fn the_key_of_a_relation_column_takes_the_value_of_its_entry() {
    let inner = Value::Object(
        [
            ("\u{0}r0:id".to_string(), Value::Integer(1)),
            ("\u{0}r1:id".to_string(), Value::Integer(10)),
        ]
        .into_iter()
        .collect(),
    );
    assert_eq!(
        computed(
            inner,
            "\u{0}r1:id",
            nodedb_query::SqlExpr::Column("\u{0}r0:id".into())
        ),
        Some(Value::Integer(1))
    );
}
