use super::*;

fn int(v: i64) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(v)).unwrap())
}

fn text(s: &str) -> UpdateValue {
    UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::String(s.into())).unwrap())
}

fn decode(bytes: &[u8]) -> Value {
    nodedb_types::value_from_msgpack(bytes).unwrap()
}

fn crs() -> nodedb_crs::CrsContext<'static> {
    nodedb_crs::CrsContext::builtin_only()
}

#[test]
fn merges_into_empty_document() {
    let result = merge_field_updates(
        "c",
        b"k",
        None,
        &[("score".to_string(), int(42))],
        &[],
        false,
        &crs(),
    )
    .unwrap();
    assert_eq!(result.fields_added, 1);
    assert_eq!(
        decode(&result.new_value).get("score"),
        Some(&Value::Integer(42))
    );
}

#[test]
fn overwrite_does_not_count_as_added() {
    let existing = {
        let mut m = std::collections::HashMap::new();
        m.insert("score".to_string(), Value::Integer(1));
        nodedb_types::value_to_msgpack(&Value::Object(m)).unwrap()
    };
    let result = merge_field_updates(
        "c",
        b"k",
        Some(&existing),
        &[("score".to_string(), int(2))],
        &[],
        false,
        &crs(),
    )
    .unwrap();
    assert_eq!(result.fields_added, 0);
    assert_eq!(
        decode(&result.new_value).get("score"),
        Some(&Value::Integer(2))
    );
}

#[test]
fn empty_value_bytes_set_null() {
    let result = merge_field_updates(
        "c",
        b"k",
        None,
        &[("f".to_string(), UpdateValue::Literal(Vec::new()))],
        &[],
        false,
        &crs(),
    )
    .unwrap();
    assert_eq!(decode(&result.new_value).get("f"), Some(&Value::Null));
}

#[test]
fn declared_column_is_retyped_and_range_checked() {
    let declared = [DeclaredColumn::from_declared("n", "SMALLINT").expect("smallint")];
    let result = merge_field_updates(
        "c",
        b"k",
        None,
        &[("n".to_string(), int(7))],
        &declared,
        false,
        &crs(),
    )
    .expect("fits smallint");
    assert_eq!(decode(&result.new_value).get("n"), Some(&Value::Integer(7)));

    let err = merge_field_updates(
        "c",
        b"k",
        None,
        &[("n".to_string(), int(40000))],
        &declared,
        false,
        &crs(),
    )
    .expect_err("past smallint");
    assert!(
        matches!(err, ErrorCode::NumericValueOutOfRange { .. }),
        "{err:?}"
    );
}

#[test]
fn raw_body_is_a_type_mismatch_not_replaced_by_a_map() {
    for body in [b"first".as_slice(), b"1".as_slice()] {
        let err = merge_field_updates(
            "c",
            b"k",
            Some(body),
            &[("f".to_string(), int(1))],
            &[],
            false,
            &crs(),
        )
        .expect_err("HSET on a bare-value key must be refused");
        match err {
            ErrorCode::TypeMismatch { collection, .. } => assert_eq!(collection, "c"),
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
        let err = merge_field_updates(
            "c",
            b"k",
            Some(body),
            &[("value".to_string(), text("two"))],
            &[],
            false,
            &crs(),
        )
        .expect_err("HSET setting 'value' on a bare-value key must still be refused");
        match err {
            ErrorCode::TypeMismatch { collection, .. } => assert_eq!(collection, "c"),
            other => panic!("expected TypeMismatch, got {other:?}"),
        }
    }
}

#[test]
fn raw_body_allows_sql_value_update_and_keeps_raw_shape() {
    let result = merge_field_updates(
        "c",
        b"k",
        Some(b"first"),
        &[("value".to_string(), text("two"))],
        &[],
        true,
        &crs(),
    )
    .expect("SQL UPDATE on value must succeed");
    assert_eq!(result.new_value, b"two".to_vec());

    let err = merge_field_updates(
        "c",
        b"k",
        Some(b"first"),
        &[("n".to_string(), int(1))],
        &[],
        true,
        &crs(),
    )
    .expect_err("SQL UPDATE setting a non-value column on raw row must refuse");
    assert!(matches!(err, ErrorCode::TypeMismatch { .. }), "{err:?}");
}

#[test]
fn corrupt_map_body_is_an_error_not_an_empty_document() {
    // fixmap header claiming one entry, then nothing: an opaque value,
    // which a field merge refuses instead of merging onto an empty map.
    let err = merge_field_updates(
        "c",
        b"k",
        Some(&[0x81]),
        &[("f".to_string(), int(1))],
        &[],
        false,
        &crs(),
    )
    .expect_err("a truncated body must not merge onto an empty map");
    assert!(matches!(err, ErrorCode::TypeMismatch { .. }), "{err:?}");
}

#[test]
fn declared_uuid_column_canonicalizes_to_lowercase_native_uuid() {
    let uuid_col = DeclaredColumn::from_column_def(&nodedb_types::columnar::ColumnDef::nullable(
        "u",
        ColumnType::Uuid,
    ))
    .expect("uuid declared column");
    let upper = "550E8400-E29B-41D4-A716-446655440000";
    let lower = "550e8400-e29b-41d4-a716-446655440000";
    let result = merge_field_updates(
        "c",
        b"k",
        None,
        &[("u".to_string(), text(upper))],
        std::slice::from_ref(&uuid_col),
        false,
        &crs(),
    )
    .expect("valid uppercase uuid");
    let (row, shape) = kv_body_to_row(&result.new_value).expect("decode stored kv row");
    assert_eq!(shape, KvBodyShape::Native);
    assert_eq!(row.get("u"), Some(&Value::Uuid(lower.into())));

    let err = merge_field_updates(
        "c",
        b"k",
        None,
        &[("u".to_string(), text("not-a-uuid"))],
        &[uuid_col],
        false,
        &crs(),
    )
    .expect_err("invalid uuid must be refused");
    assert!(
        matches!(err, ErrorCode::InvalidTextRepresentation { .. }),
        "{err:?}"
    );
}
