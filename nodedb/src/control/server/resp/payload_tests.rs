use nodedb_types::{DatabaseId, TenantId, Value};

use crate::control::security::auth_context::AuthContext;
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

use super::*;

fn role_redaction(collection: &str, role: &str) -> QueryRedaction {
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };
    let parsed_role = match role {
        "readwrite" => Role::ReadWrite,
        "readonly" => Role::ReadOnly,
        other => Role::Custom(other.into()),
    };
    let ident = AuthenticatedIdentity::new_regular(
        1,
        "tester",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![parsed_role],
        None,
        DatabaseSet::All,
    );
    let auth = AuthContext::from_identity(&ident, "test".into());
    QueryRedaction::for_collections(
        TenantId::new(1),
        &auth,
        vec![(String::new(), collection.to_string())],
    )
}

fn policy(collection: &str, role: &str, field: &str, mode: RedactionMode) -> RedactionPolicy {
    RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: 1,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode,
        }],
    }
}

#[test]
fn redacted_scan_keys_masks_raw_set_row_under_declared_pk() {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(
        [
            ("key".to_string(), Value::String("alice@secret".into())),
            ("value".to_string(), Value::String("v1".into())),
        ]
        .into_iter()
        .collect(),
    )]))
    .expect("encode scan payload");

    let store = RedactionStore::new();
    store.create_policy(policy(
        "accounts",
        "readwrite",
        "email",
        RedactionMode::Mask("***".into()),
    ));
    let redaction = role_redaction("accounts", "readwrite");

    let keys =
        redacted_scan_keys(&payload, Some(&redaction), &store, "email").expect("decode scan keys");
    assert_eq!(keys, vec![b"***".to_vec()]);
}

#[test]
fn redacted_scan_keys_honors_literal_key_rule_and_drops_nulled_keys() {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![Value::Object(
        [
            ("key".to_string(), Value::String("alice@secret".into())),
            ("email".to_string(), Value::String("alice@secret".into())),
            ("note".to_string(), Value::String("n1".into())),
        ]
        .into_iter()
        .collect(),
    )]))
    .expect("encode scan payload");

    let store = RedactionStore::new();
    store.create_policy(policy(
        "accounts",
        "readwrite",
        "key",
        RedactionMode::Mask("[redacted]".into()),
    ));
    let redaction = role_redaction("accounts", "readwrite");
    let keys =
        redacted_scan_keys(&payload, Some(&redaction), &store, "email").expect("decode scan keys");
    assert_eq!(keys, vec![b"[redacted]".to_vec()]);

    let store_null = RedactionStore::new();
    store_null.create_policy(policy(
        "accounts",
        "readwrite",
        "email",
        RedactionMode::Null,
    ));
    let dropped = redacted_scan_keys(&payload, Some(&redaction), &store_null, "email")
        .expect("decode scan keys");
    assert!(dropped.is_empty());
    let _ = DatabaseId::DEFAULT;
}

#[test]
fn scan_row_count_reads_msgpack_array_header() {
    assert_eq!(scan_row_count(&[]), Some(0));

    let empty = nodedb_types::value_to_msgpack(&Value::Array(vec![])).expect("encode empty");
    assert_eq!(scan_row_count(&empty), Some(0));

    let three = nodedb_types::value_to_msgpack(&Value::Array(vec![
        Value::Object(
            [("key".into(), Value::String("a".into()))]
                .into_iter()
                .collect(),
        ),
        Value::Object(
            [("key".into(), Value::String("b".into()))]
                .into_iter()
                .collect(),
        ),
        Value::Object(
            [("key".into(), Value::String("c".into()))]
                .into_iter()
                .collect(),
        ),
    ]))
    .expect("encode three");
    assert_eq!(scan_row_count(&three), Some(3));

    assert_eq!(scan_row_count(b"not-msgpack-array"), None);
}
