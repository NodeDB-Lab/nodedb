use super::*;
use crate::control::security::catalog::trigger_types::{
    TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};
use crate::control::security::catalog::{StoredCollection, StoredTrigger};
use crate::control::security::credential::CredentialStore;
use nodedb_types::DatabaseId;

#[test]
fn trigger_collection_relationship_is_scoped_to_trigger_database() {
    let directory = tempfile::tempdir().expect("create integrity catalog directory");
    let store = CredentialStore::open(&directory.path().join("system.redb"))
        .expect("open integrity catalog");
    let catalog = store.catalog();

    let collection = StoredCollection::stamped_for_test(1, "orders", "owner");
    catalog
        .put_collection(DatabaseId::DEFAULT, &collection)
        .expect("store default database collection");
    let trigger = StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::new(55),
        name: "audit_orders".into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: "BEGIN END".into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Invoker,
        batch_mode: TriggerBatchMode::BatchSafe,
        owner: "owner".into(),
        created_at: 0,
        descriptor_version: 1,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    catalog.put_trigger(&trigger).expect("store trigger");

    let violations = verify_redb_integrity(catalog);
    assert!(violations.iter().any(|violation| {
        matches!(
            &violation.kind,
            DivergenceKind::DanglingReference {
                from_kind: "trigger",
                from_key,
                to_kind: "collection",
                to_key,
            } if from_key == "55:1:audit_orders" && to_key == "55:1:orders"
        )
    }));
}

fn rls_policy(database_id: u64, collection: &str, display_collection: &str) -> StoredRlsPolicy {
    StoredRlsPolicy {
        tenant_id: 1,
        database_id,
        collection: collection.into(),
        display_collection: display_collection.into(),
        name: "own_rows".into(),
        policy_type_tag: 0,
        predicate_text: String::new(),
        mode_tag: 0,
        on_deny_json: "\"Silent\"".into(),
        enabled: true,
        created_by: "owner".into(),
        created_at: 0,
    }
}

fn rls_violations(policy: &StoredRlsPolicy) -> Vec<Divergence> {
    let directory = tempfile::tempdir().expect("create integrity catalog directory");
    let store = CredentialStore::open(&directory.path().join("system.redb"))
        .expect("open integrity catalog");
    let catalog = store.catalog();
    let database_id = DatabaseId::new(1024);
    let mut collection = StoredCollection::stamped_for_test(1, "pat", "owner");
    collection.database_id = database_id;
    catalog
        .put_collection(database_id, &collection)
        .expect("store named database collection");
    catalog.put_rls_policy(policy).expect("store rls policy");
    verify_redb_integrity(catalog)
        .into_iter()
        .filter(|violation| {
            matches!(
                &violation.kind,
                DivergenceKind::DanglingReference {
                    from_kind: "rls_policy",
                    ..
                }
            )
        })
        .collect()
}

#[test]
fn rls_policy_on_a_named_database_collection_is_not_dangling() {
    let violations = rls_violations(&rls_policy(1024, "1024/pat", "pat"));
    assert!(violations.is_empty(), "{violations:?}");
}

/// A row without a display name is malformed and resolves no collection.
#[test]
fn rls_policy_row_without_display_name_is_dangling() {
    let violations = rls_violations(&rls_policy(1024, "1024/pat", ""));
    assert_eq!(violations.len(), 1, "{violations:?}");
}

#[test]
fn rls_policy_on_a_collection_the_database_lacks_is_dangling() {
    let violations = rls_violations(&rls_policy(1024, "1024/ghost", "ghost"));
    assert_eq!(violations.len(), 1, "{violations:?}");
}

#[test]
fn builtin_role_detection() {
    assert!(is_builtin_role("superuser"));
    assert!(is_builtin_role("readonly"));
    assert!(is_builtin_role("monitor"));
    assert!(!is_builtin_role("admin"));
    assert!(!is_builtin_role("custom_auditor"));
}
