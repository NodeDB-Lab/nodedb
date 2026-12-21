use super::*;

/// Each positional result is paired with its key into a `{key, value}`
/// row; a missing key stays `null` and the value keeps its type.
#[test]
fn wrap_batch_get_pairs_keys_with_positional_values() {
    let keys = vec![b"k1".to_vec(), b"k2".to_vec()];
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
        Value::String("dmFs".into()),
        Value::Null,
    ]))
    .expect("encode");

    let wrapped = wrap_batch_get(&keys, &payload, None);
    let Value::Array(rows) = decode_payload_value(&wrapped).expect("decode") else {
        panic!("wrapped payload must be an array");
    };
    let Value::Object(first) = &rows[0] else {
        panic!("row must be an object");
    };
    assert_eq!(first["key"], Value::String("k1".into()));
    assert_eq!(first["value"], Value::String("dmFs".into()));
    let Value::Object(second) = &rows[1] else {
        panic!("row must be an object");
    };
    assert_eq!(second["key"], Value::String("k2".into()));
    assert_eq!(second["value"], Value::Null);
}

/// Declared primary-key name is injected alongside `key` in BatchGet.
#[test]
fn wrap_batch_get_injects_declared_pk_alias() {
    let keys = vec![b"foo".to_vec()];
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![Value::String("YmFy".into())]))
        .expect("encode");

    let wrapped = wrap_batch_get(&keys, &payload, Some("k"));
    let Value::Array(rows) = decode_payload_value(&wrapped).expect("decode") else {
        panic!("wrapped payload must be an array");
    };
    let Value::Object(first) = &rows[0] else {
        panic!("row must be an object");
    };
    assert_eq!(first["key"], Value::String("foo".into()));
    assert_eq!(first["k"], Value::String("foo".into()));
    assert_eq!(first["value"], Value::String("YmFy".into()));
}

/// A payload that is not an array passes through unchanged.
#[test]
fn wrap_batch_get_passes_a_non_array_payload_through() {
    let payload = nodedb_types::value_to_msgpack(&Value::Integer(1)).expect("encode");
    assert_eq!(wrap_batch_get(&[b"k".to_vec()], &payload, None), payload);
}

#[test]
fn wrap_get_distinguishes_absent_from_empty_string() {
    use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
    use nodedb_types::{DatabaseId, SystemTimeScope};

    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv_coll"),
        key: b"k1".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: SystemTimeScope::Current,
    });

    let absent = apply_kv_wrap_with(&plan, b"", false, |_| None).expect("absent");
    assert!(absent.is_empty());

    let present_empty = apply_kv_wrap_with(&plan, b"", true, |_| None).expect("present empty");
    let Value::Object(row) = decode_payload_value(&present_empty).expect("decode") else {
        panic!("wrapped row must be an object");
    };
    assert_eq!(row["key"], Value::String("k1".into()));
    assert_eq!(row["value"], Value::String("".into()));
}
