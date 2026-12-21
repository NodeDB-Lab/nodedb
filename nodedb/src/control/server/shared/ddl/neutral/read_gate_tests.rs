use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::wal::WalManager;

#[test]
fn non_default_database_qualifies_rls_and_redaction_lookups() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("read-gate-db.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let db = DatabaseId::new(2);
    let tenant = TenantId::new(1);
    let qualified = nodedb_types::QualifiedCollection::new(db, "orders")
        .as_str()
        .to_string();

    state
        .rls
        .create_policy(RlsPolicy {
            name: "owner_only".to_string(),
            collection: qualified.clone(),
            display_collection: "orders".to_string(),
            tenant_id: tenant.as_u64(),
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("id".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create rls policy");
    state.redaction.create_policy(RedactionPolicy {
        name: "mask_ssn".to_string(),
        tenant_id: tenant.as_u64(),
        collection: qualified,
        display_collection: "orders".to_string(),
        for_role: "readwrite".to_string(),
        rules: vec![RedactionRule {
            field: "ssn".to_string(),
            mode: RedactionMode::Mask("***".to_string()),
        }],
    });

    let caller = AuthenticatedIdentity::new_regular(
        5,
        "reader",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![db]),
    );

    let gate = CollectionReadGate::for_request(&state, &caller, db).expect("gate");
    let rls_err = gate
        .refuse_if_read_policy("orders", "test op")
        .expect_err("non-default DB read policy must refuse bare name");
    assert_eq!(rls_err.sqlstate, FEATURE_NOT_SUPPORTED);

    let redact_err = gate
        .refuse_if_field_redacted("orders", "ssn", "test op")
        .expect_err("non-default DB redaction rule must refuse bare name");
    assert_eq!(redact_err.sqlstate, FEATURE_NOT_SUPPORTED);
}

#[test]
fn require_kv_engine_allows_kv_and_refuses_other_engines_and_missing() {
    use nodedb_types::CollectionType;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("read-gate-kv.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let tenant = TenantId::new(1);
    let mut doc_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
        tenant.as_u64(),
        "docs",
        "admin",
    );
    doc_coll.collection_type = CollectionType::document();
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &doc_coll)
        .expect("put docs");

    let mut kv_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
        tenant.as_u64(),
        "kv_items",
        "admin",
    );
    let kv_schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .expect("kv schema");
    kv_coll.collection_type = CollectionType::kv(kv_schema);
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &kv_coll)
        .expect("put kv");

    let caller = AuthenticatedIdentity::new_regular(
        1,
        "admin",
        tenant,
        AuthMethod::Trust,
        vec![Role::Superuser],
        None,
        DatabaseSet::All,
    );
    let gate = CollectionReadGate::for_request(&state, &caller, DatabaseId::DEFAULT).expect("gate");

    assert!(gate.require_kv_engine("kv_items", "WEIGHTED_PICK").is_ok());

    let doc_err = gate
        .require_kv_engine("docs", "WEIGHTED_PICK")
        .expect_err("document collection must be refused by require_kv_engine");
    assert_eq!(doc_err.sqlstate, FEATURE_NOT_SUPPORTED);

    let missing_err = gate
        .require_kv_engine("missing", "WEIGHTED_PICK")
        .expect_err("missing collection must return UNDEFINED_TABLE");
    assert_eq!(missing_err.sqlstate, UNDEFINED_TABLE);
}
