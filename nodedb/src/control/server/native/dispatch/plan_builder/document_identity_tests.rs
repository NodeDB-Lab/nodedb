use super::*;

fn decoded(body: &[u8]) -> Value {
    nodedb_types::value_from_msgpack(body).expect("stored body decodes")
}

fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => map.get(name),
        other => panic!("stored body must be a map, got {other:?}"),
    }
}

fn packed(entries: &[(&str, Value)]) -> Vec<u8> {
    let map = entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode")
}

fn assert_refused_naming_both(result: crate::Result<Vec<u8>>, body_id: &str) {
    match result {
        Err(crate::Error::BadRequest { detail }) => {
            assert!(detail.contains("'d1'"), "names the document id: {detail}");
            assert!(detail.contains(body_id), "names the body id: {detail}");
        }
        other => panic!("expected BadRequest, got {other:?}"),
    }
}

/// A native body keeps every field's exact type: a Decimal keeps its
/// scale, and a UUID, an instant and bytes stay typed. It gains the
/// document id and stays native. A native body naming another id is
/// refused.
#[test]
fn a_native_body_keeps_its_types_and_gains_the_document_id() {
    let at = nodedb_types::NdbDateTime::from_micros(1_700_000_000_000_000);
    let fields: std::collections::HashMap<String, Value> = [
        (
            "price".to_string(),
            Value::Decimal("12.50".parse().unwrap()),
        ),
        (
            "uid".to_string(),
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        ("at".to_string(), Value::DateTime(at)),
        ("blob".to_string(), Value::Bytes(vec![0, 255])),
    ]
    .into();
    let body = zerompk::to_msgpack_vec(&Value::Object(fields.clone())).unwrap();
    let stored = identified_body(&body, "d1", "id").expect("native body");
    assert!(crate::data::executor::response_codec::is_native_row(
        &stored
    ));
    let Value::Object(read) = nodedb_types::object_msgpack::decode_object(&stored).unwrap() else {
        panic!("object");
    };
    assert_eq!(read.get("id"), Some(&Value::String("d1".into())));
    for (name, value) in &fields {
        assert_eq!(read.get(name), Some(value), "field {name}");
    }

    let mut other = fields;
    other.insert("id".into(), Value::String("mine".into()));
    let body = zerompk::to_msgpack_vec(&Value::Object(other)).unwrap();
    assert_refused_naming_both(identified_body(&body, "d1", "id"), "mine");
}

#[test]
fn the_identity_column_is_the_declared_key_else_id() {
    assert_eq!(identity_column(None), "id");
    assert_eq!(identity_column(Some("sku".into())), "sku");
}

#[test]
fn json_body_gains_the_document_id() {
    let body = identified_body(br#"{"body":"hello"}"#, "d1", "id").expect("json object");
    let value = decoded(&body);
    assert_eq!(field(&value, "id"), Some(&Value::String("d1".into())));
    assert_eq!(field(&value, "body"), Some(&Value::String("hello".into())));
}

#[test]
fn msgpack_body_gains_the_document_id() {
    let body = packed(&[("n", Value::Integer(7))]);
    let value = decoded(&identified_body(&body, "d2", "id").expect("msgpack map"));
    assert_eq!(field(&value, "id"), Some(&Value::String("d2".into())));
    assert_eq!(field(&value, "n"), Some(&Value::Integer(7)));
}

#[test]
fn a_declared_key_carries_the_document_id_instead_of_id() {
    let body = identified_body(br#"{"name":"pen"}"#, "d1", "sku").expect("json object");
    let value = decoded(&body);
    assert_eq!(field(&value, "sku"), Some(&Value::String("d1".into())));
    assert_eq!(field(&value, "id"), None);

    let body = packed(&[("name", Value::String("pen".into()))]);
    let value = decoded(&identified_body(&body, "d1", "sku").expect("msgpack map"));
    assert_eq!(field(&value, "sku"), Some(&Value::String("d1".into())));
    assert_eq!(field(&value, "id"), None);
}

#[test]
fn a_declared_key_naming_another_id_is_refused() {
    assert_refused_naming_both(identified_body(br#"{"sku":"other"}"#, "d1", "sku"), "other");
    let body = packed(&[("sku", Value::String("other".into()))]);
    assert_refused_naming_both(identified_body(&body, "d1", "sku"), "other");
    // `id` is an ordinary field once another column is the key.
    assert!(identified_body(br#"{"id":"x"}"#, "d1", "sku").is_ok());
}

#[test]
fn a_body_naming_another_id_is_refused() {
    assert_refused_naming_both(identified_body(br#"{"id":"mine"}"#, "d1", "id"), "mine");
    assert_refused_naming_both(identified_body(br#"{"id":5}"#, "d1", "id"), "5");
    let body = packed(&[("id", Value::String("mine".into()))]);
    assert_refused_naming_both(identified_body(&body, "d1", "id"), "mine");
    let body = packed(&[("id", Value::Integer(5))]);
    assert_refused_naming_both(identified_body(&body, "d1", "id"), "5");
}

#[test]
fn a_body_naming_its_own_id_is_accepted() {
    let body = identified_body(br#"{"id":"d1","n":1}"#, "d1", "id").expect("json object");
    assert_eq!(
        field(&decoded(&body), "id"),
        Some(&Value::String("d1".into()))
    );
    let body = packed(&[("id", Value::String("d1".into()))]);
    let stored = identified_body(&body, "d1", "id").expect("msgpack map");
    assert_eq!(
        field(&decoded(&stored), "id"),
        Some(&Value::String("d1".into()))
    );
}

#[test]
fn a_u64_above_i64_max_keeps_its_number() {
    let body =
        identified_body(br#"{"big":18446744073709551615}"#, "d1", "id").expect("json object");
    assert_eq!(
        field(&decoded(&body), "big"),
        Some(&Value::Decimal(rust_decimal::Decimal::from(u64::MAX)))
    );
    let json = nodedb_types::json_from_msgpack(&body).expect("json read");
    assert_eq!(json["big"].as_u64(), Some(u64::MAX));
}

#[test]
fn a_non_object_body_is_refused() {
    assert!(identified_body(b"[1,2]", "d1", "id").is_err());
    assert!(identified_body(b"", "d1", "id").is_err());
}

#[test]
fn only_schemaless_documents_store_identified_bodies() {
    use nodedb_types::DocumentMode;
    assert!(stores_schemaless_bodies(None));
    assert!(stores_schemaless_bodies(Some(&CollectionType::Document(
        DocumentMode::Schemaless
    ))));
}

fn strict(key: &str, key_type: nodedb_types::columnar::ColumnType) -> CollectionType {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    let schema = StrictSchema::new(vec![
        ColumnDef::required(key, key_type).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::String),
    ])
    .expect("strict schema");
    CollectionType::Document(DocumentMode::Strict(schema))
}

#[test]
fn a_strict_body_gains_the_document_id_under_its_primary_key() {
    use nodedb_types::columnar::ColumnType;
    let rule = BodyIdentity::of(Some(&strict("sku", ColumnType::String)), None);
    assert_eq!(rule, BodyIdentity::Strict("sku".into()));
    let stored = rule.apply("c", br#"{"v":"a"}"#, "n1").expect("strict body");
    let Value::Object(read) = nodedb_types::object_msgpack::decode_object(&stored).unwrap() else {
        panic!("object");
    };
    assert_eq!(read.get("sku"), Some(&Value::String("n1".into())));
    assert_eq!(read.get("id"), None);
}

#[test]
fn a_strict_body_key_is_matched_by_its_key_form() {
    use nodedb_types::columnar::ColumnType;
    let rule = BodyIdentity::of(Some(&strict("id", ColumnType::Int64)), None);
    let body = packed(&[("id", Value::Integer(5))]);
    assert!(rule.apply("c", &body, "5").is_ok());
    assert_refused_naming_both(rule.apply("c", &body, "d1"), "5");
}

#[test]
fn a_rowid_strict_collection_refuses_a_keyed_write() {
    use nodedb_types::columnar::ColumnType;
    let rule = BodyIdentity::of(Some(&strict(ROWID_COLUMN, ColumnType::Int64)), None);
    assert_eq!(rule, BodyIdentity::StrictRowid);
    assert!(matches!(
        rule.apply("c", br#"{"v":"a"}"#, "n1"),
        Err(crate::Error::BadRequest { .. })
    ));
}

#[test]
fn a_schemaless_rule_names_the_declared_key_else_id() {
    assert_eq!(
        BodyIdentity::of(None, None),
        BodyIdentity::Schemaless("id".into())
    );
    assert_eq!(
        BodyIdentity::of(None, Some("sku".into())),
        BodyIdentity::Schemaless("sku".into())
    );
}
