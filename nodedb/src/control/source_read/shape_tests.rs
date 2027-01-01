use super::*;
use crate::bridge::expr_eval::SqlExpr;
use nodedb_types::Value;

fn row(pairs: &[(&str, Value)]) -> Vec<u8> {
    let map = pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode row")
}

fn decode(bytes: &[u8]) -> Value {
    nodedb_types::decode_object(bytes).expect("decode row")
}

#[test]
fn an_empty_map_passes_the_row_through() {
    let shaper = RowShaper::decode(&[]).expect("decode map");
    let input = row(&[("a", Value::Integer(1))]);
    assert_eq!(
        shaper
            .shape(input.clone(), &nodedb_crs::CrsContext::builtin_only())
            .expect("shape"),
        input
    );
}

/// Mutation: encode the row as it is, and the target stores the working key.
#[test]
fn a_whole_row_leaves_out_a_working_key() {
    let shaper = RowShaper::decode(&[]).expect("decode map");
    let fields = [
        ("a".to_string(), Value::Integer(1)),
        ("\0\0window_1_0".to_string(), Value::Integer(9)),
    ];
    let shaped = shaper
        .shape_value(
            &Value::Object(fields.into_iter().collect()),
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("shape");
    let Value::Object(map) = decode(&shaped) else {
        panic!("shaped row is not an object");
    };
    assert_eq!(map.keys().collect::<Vec<_>>(), ["a"]);
}

/// Mutation: pass an internal key through untouched, and the target stores `\u{0}0:m`.
#[test]
fn a_whole_row_strips_single_internal_key_and_refuses_duplicates() {
    let shaper = RowShaper::decode(&[]).expect("decode map");
    let single = [
        ("a".to_string(), Value::Integer(1)),
        ("\u{0}0:m".to_string(), Value::Integer(4)),
    ];
    let shaped = shaper
        .shape_value(
            &Value::Object(single.into_iter().collect()),
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("shape single");
    let Value::Object(map) = decode(&shaped) else {
        panic!("shaped row is not an object");
    };
    assert_eq!(map.get("a"), Some(&Value::Integer(1)));
    assert_eq!(map.get("m"), Some(&Value::Integer(4)));
    assert!(!map.keys().any(|k| k.starts_with(COMPUTED_KEY_MARK)));

    let dup = [
        ("\u{0}0:id".to_string(), Value::Integer(1)),
        ("\u{0}3:id".to_string(), Value::Integer(10)),
    ];
    assert!(
        shaper
            .shape_value(
                &Value::Object(dup.into_iter().collect()),
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .is_err()
    );
}

#[test]
fn a_map_renames_and_drops_columns() {
    let columns = vec![ComputedColumn {
        alias: "target".into(),
        expr: SqlExpr::Column("out".into()),
    }];
    let bytes = zerompk::to_msgpack_vec(&columns).expect("encode map");
    let shaper = RowShaper::decode(&bytes).expect("decode map");
    let shaped = shaper
        .shape(
            row(&[("out", Value::Integer(7)), ("extra", Value::Bool(true))]),
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("shape");
    let Value::Object(map) = decode(&shaped) else {
        panic!("shaped row is not an object");
    };
    assert_eq!(map.len(), 1);
    assert_eq!(map.get("target"), Some(&Value::Integer(7)));
}

#[test]
fn an_absent_source_column_is_null() {
    let columns = vec![ComputedColumn {
        alias: "target".into(),
        expr: SqlExpr::Column("missing".into()),
    }];
    let bytes = zerompk::to_msgpack_vec(&columns).expect("encode map");
    let shaper = RowShaper::decode(&bytes).expect("decode map");
    let shaped = shaper
        .shape(row(&[]), &nodedb_crs::CrsContext::builtin_only())
        .expect("shape");
    let Value::Object(map) = decode(&shaped) else {
        panic!("shaped row is not an object");
    };
    assert_eq!(map.get("target"), Some(&Value::Null));
}

/// A native source row keeps its field types through a column map, a
/// plain array field stays an array, and a malformed native row fails.
#[test]
fn a_native_row_keeps_its_types() {
    let decimal = Value::Decimal("123.45".parse().expect("decimal"));
    let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
    let at = Value::DateTime(nodedb_types::NdbDateTime::from_micros(
        1_700_000_000_000_000,
    ));
    let nested = Value::Object([("k".to_owned(), Value::Integer(1))].into());
    let tags = Value::Array(vec![Value::Integer(7), Value::String("x".into())]);
    let source = Value::Object(
        [
            ("price".to_owned(), decimal.clone()),
            ("uid".to_owned(), uuid.clone()),
            ("at".to_owned(), at.clone()),
            ("meta".to_owned(), nested.clone()),
            ("tags".to_owned(), tags.clone()),
        ]
        .into(),
    );
    let columns: Vec<ComputedColumn> = ["price", "uid", "at", "meta", "tags"]
        .into_iter()
        .map(|name| ComputedColumn {
            alias: name.into(),
            expr: SqlExpr::Column(name.into()),
        })
        .collect();
    let bytes = zerompk::to_msgpack_vec(&columns).expect("encode map");
    let shaper = RowShaper::decode(&bytes).expect("decode map");
    let crs = nodedb_crs::CrsContext::builtin_only();

    let native = zerompk::to_msgpack_vec(&source).expect("encode native row");
    let shaped = shaper.shape(native, &crs).expect("shape native row");
    assert_eq!(decode(&shaped), source);

    let plain = nodedb_types::value_to_msgpack(&source).expect("encode plain row");
    let from_plain = shaper.shape(plain.clone(), &crs).expect("shape plain row");
    assert_eq!(
        decode(&from_plain),
        nodedb_types::value_from_msgpack(&plain).expect("decode plain row")
    );

    let malformed = vec![0x92, 0x07, 0x81, 0xa1, b'a', 0x92, 0x63, 0x01];
    assert!(matches!(
        shaper.shape(malformed, &crs),
        Err(crate::Error::Serialization { .. })
    ));
}
