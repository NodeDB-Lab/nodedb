use std::collections::HashMap;
use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::wal::WalManager;
use nodedb_types::Value;

#[test]
fn extract_row_weight_handles_valid_and_rejects_nan_inf_negative_nonnumeric() {
    let make_row = |v: Value| {
        Value::Object(HashMap::from([
            ("key".to_string(), Value::String("k1".into())),
            ("w".to_string(), v),
        ]))
    };

    assert_eq!(
        extract_row_weight(&make_row(Value::Integer(5)), "w", "k1").unwrap(),
        5.0
    );
    assert_eq!(
        extract_row_weight(&make_row(Value::Float(2.5)), "w", "k1").unwrap(),
        2.5
    );
    assert_eq!(
        extract_row_weight(&make_row(Value::Null), "w", "k1").unwrap(),
        0.0
    );
    assert_eq!(
        extract_row_weight(&Value::Object(HashMap::new()), "w", "k1").unwrap(),
        0.0
    );
    assert_eq!(
        extract_row_weight(
            &make_row(Value::Decimal(rust_decimal::Decimal::new(125, 2))),
            "w",
            "k1"
        )
        .unwrap(),
        1.25
    );

    for bad in [
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(-0.5),
        Value::Integer(-1),
        Value::Decimal(rust_decimal::Decimal::new(-1, 0)),
        Value::String("NaN".into()),
        Value::String("inf".into()),
        Value::String("-3".into()),
        Value::String("abc".into()),
        Value::Bool(true),
    ] {
        assert!(
            extract_row_weight(&make_row(bad.clone()), "w", "k1").is_err(),
            "weight {bad:?} must be rejected"
        );
    }
}

#[tokio::test]
async fn weighted_pick_rejects_non_kv_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("wp-engine.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let tenant = crate::types::TenantId::new(1);
    let mut doc_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
        tenant.as_u64(),
        "not_kv",
        "admin",
    );
    doc_coll.collection_type = nodedb_types::CollectionType::document();
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &doc_coll)
        .expect("put doc coll");

    let caller = AuthenticatedIdentity::from_catalog_principal(
        crate::control::security::identity::CatalogPrincipal {
            user_id: 1,
            username: "admin".to_string(),
            tenant_id: tenant,
            auth_method: AuthMethod::Trust,
            roles: vec![Role::Superuser],
            is_superuser: true,
            default_database: None,
            accessible_databases: DatabaseSet::All,
        },
    );
    let err = weighted_pick(
        &state,
        &caller,
        DatabaseId::DEFAULT,
        "SELECT * FROM WEIGHTED_PICK('not_kv', weight => 'w', count => 1)",
    )
    .await
    .expect_err("WEIGHTED_PICK on document collection must fail");
    assert_eq!(err.sqlstate, "0A000");
}
