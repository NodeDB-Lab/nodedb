use super::super::test_support::{redaction_for, store_with_mask};
use super::*;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

/// The RESP `GET` shape for a row of typed columns: the stored bytes are a
/// msgpack map keyed by field name, handed to the client verbatim. Before
/// the fix the Redis wire shipped them unredacted.
#[test]
fn stored_msgpack_map_value_is_masked_field_by_field() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut value = nodedb_types::json_to_msgpack(&serde_json::json!({
        "email": "a@b.c",
        "name": "Alice",
    }))
    .expect("encode stored value");

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    let decoded = nodedb_types::json_from_msgpack(&value).expect("decode redacted value");
    assert_eq!(decoded["email"], "***");
    assert_eq!(decoded["name"], "Alice");
}

/// A role the policy does not name reads the stored bytes unchanged — and
/// byte-identical, not a re-encoded round trip.
#[test]
fn stored_value_is_byte_identical_for_an_unruled_role() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "analyst");
    let original = nodedb_types::json_to_msgpack(&serde_json::json!({"email": "a@b.c"}))
        .expect("encode stored value");
    let mut value = original.clone();

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    assert_eq!(value, original);
}

/// No policy at all must leave the bytes exactly as delivered.
#[test]
fn stored_value_is_byte_identical_without_any_policy() {
    let store = RedactionStore::new();
    let redaction = redaction_for("users", "support");
    let original = b"plain-resp-set-value".to_vec();
    let mut value = original.clone();

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);
    redact_stored_value_bytes(None, &store, &mut value);

    assert_eq!(value, original);
}

/// A `SET key value` writes opaque bytes; every SQL-side scan of that row
/// presents them under the column `value`, so that is the rule that
/// covers them on the Redis wire too.
#[test]
fn single_value_stored_form_is_masked_under_the_value_column() {
    let store = store_with_mask("cache", "support", "value", "***");
    let redaction = redaction_for("cache", "support");
    let mut value = b"secret-token".to_vec();

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    assert_eq!(value, b"***".to_vec());
}

/// A `Null` rule on the single-value form leaves nothing to deliver, so
/// the value is cleared and the read presents as a miss.
#[test]
fn single_value_null_rule_clears_the_stored_value() {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: "cache_support_value".into(),
        tenant_id: 1,
        collection: "cache".into(),
        display_collection: "cache".into(),
        for_role: "support".into(),
        rules: vec![RedactionRule {
            field: "value".into(),
            mode: RedactionMode::Null,
        }],
    });
    let redaction = redaction_for("cache", "support");
    let mut value = b"secret-token".to_vec();

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    assert!(value.is_empty());
}

/// The device-sync shape: the stored row map is shipped verbatim inside a
/// snapshot envelope, so the rule has to reach it at the byte level.
#[test]
fn document_row_bytes_are_masked_field_by_field() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut row = nodedb_types::json_to_msgpack(&serde_json::json!({
        "id": "u1",
        "email": "a@b.c",
        "name": "Alice",
    }))
    .expect("encode stored row");

    assert!(redact_document_row_bytes(
        Some(&redaction),
        &store,
        &mut row
    ));

    let decoded = nodedb_types::json_from_msgpack(&row).expect("decode redacted row");
    assert_eq!(decoded["email"], "***");
    assert_eq!(decoded["name"], "Alice");
    assert_eq!(decoded["id"], "u1");
}

/// A role the policy does not name, and a store with no policy at all,
/// both leave the stored bytes byte-identical — never a re-encoded round
/// trip that could perturb the wire shape.
#[test]
fn document_row_bytes_are_byte_identical_without_a_matching_rule() {
    let store = store_with_mask("users", "support", "email", "***");
    let original = nodedb_types::json_to_msgpack(&serde_json::json!({"email": "a@b.c"}))
        .expect("encode stored row");

    let mut unruled_role = original.clone();
    assert!(redact_document_row_bytes(
        Some(&redaction_for("users", "analyst")),
        &store,
        &mut unruled_role
    ));
    assert_eq!(unruled_role, original);

    let mut no_policy = original.clone();
    assert!(redact_document_row_bytes(
        Some(&redaction_for("users", "support")),
        &RedactionStore::new(),
        &mut no_policy
    ));
    assert_eq!(no_policy, original);

    let mut no_redaction = original.clone();
    assert!(redact_document_row_bytes(None, &store, &mut no_redaction));
    assert_eq!(no_redaction, original);
}

/// A row a rule covers but whose bytes cannot be read is refused, not
/// delivered: these are exactly the bytes that would otherwise reach the
/// device unredacted.
#[test]
fn unreadable_document_row_is_refused_when_a_rule_applies() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut row = vec![0xc1_u8];

    assert!(!redact_document_row_bytes(
        Some(&redaction),
        &store,
        &mut row
    ));
}

/// A delete tombstone carries no stored row, so there is nothing to refuse.
#[test]
fn empty_document_row_is_deliverable() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let mut row = Vec::new();

    assert!(redact_document_row_bytes(
        Some(&redaction),
        &store,
        &mut row
    ));
    assert!(row.is_empty());
}

/// A rule naming a different column must not disturb an opaque value.
#[test]
fn single_value_form_is_untouched_by_a_rule_on_another_column() {
    let store = store_with_mask("cache", "support", "email", "***");
    let redaction = redaction_for("cache", "support");
    let original = b"secret-token".to_vec();
    let mut value = original.clone();

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    assert_eq!(value, original);
}

#[test]
fn stored_native_row_is_masked_field_by_field() {
    let store = store_with_mask("users", "support", "email", "***");
    let redaction = redaction_for("users", "support");
    let fields = std::collections::HashMap::from([
        (
            "email".to_owned(),
            nodedb_types::Value::String("a@b.c".to_owned()),
        ),
        (
            "name".to_owned(),
            nodedb_types::Value::String("Alice".to_owned()),
        ),
    ]);
    let mut value = nodedb_query::msgpack_scan::row_to_kv_body(
        &nodedb_types::Value::Object(fields),
        nodedb_query::msgpack_scan::KvBodyShape::Native,
    )
    .expect("encode native kv body");

    redact_stored_value_bytes(Some(&redaction), &store, &mut value);

    let (nodedb_types::Value::Object(decoded), nodedb_query::msgpack_scan::KvBodyShape::Native) =
        nodedb_query::msgpack_scan::kv_body_to_row(&value).expect("decode masked native row")
    else {
        panic!("expected native object");
    };
    assert_eq!(
        decoded.get("email"),
        Some(&nodedb_types::Value::String("***".to_owned()))
    );
    assert_eq!(
        decoded.get("name"),
        Some(&nodedb_types::Value::String("Alice".to_owned()))
    );
}
