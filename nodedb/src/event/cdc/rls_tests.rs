use super::*;
use crate::control::security::rls::RlsPolicy;
use crate::event::EventSource;
use crate::types::DatabaseId;

fn make_event(
    op: &str,
    old_val: Option<serde_json::Value>,
    new_val: Option<serde_json::Value>,
) -> CdcEvent {
    CdcEvent {
        sequence: 1,
        partition: 0,
        collection: "orders".into(),
        op: op.into(),
        row_id: "o-1".into(),
        event_time: 1_700_000_000_000,
        lsn: 10,
        index: 10,
        epoch: 1,
        database_id: DatabaseId::DEFAULT,
        tenant_id: 1,
        source: EventSource::User,
        new_value: new_val,
        old_value: old_val,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        schema_version: 0,
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
    }
}

fn owner_policy() -> RlsPolicy {
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::rls::types::PolicyType;
    let qualified = nodedb_types::QualifiedCollection::from_request(DatabaseId::DEFAULT, "orders")
        .expect("qualified orders")
        .as_str()
        .to_string();
    RlsPolicy {
        name: "owner_read".into(),
        collection: qualified,
        display_collection: "orders".into(),
        tenant_id: 1,
        policy_type: PolicyType::Read,
        compiled_predicate: Some(RlsPredicate::Compare {
            field: "owner_id".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("username".into()),
        }),
        mode: Default::default(),
        on_deny: Default::default(),
        enabled: true,
        created_by: "owner".into(),
        created_at: 0,
    }
}

fn auth_for(user_id: &str) -> AuthContext {
    let identity = crate::control::security::identity::AuthenticatedIdentity::new_regular(
        1,
        user_id,
        crate::types::TenantId::new(1),
        crate::control::security::identity::AuthMethod::Trust,
        vec![crate::control::security::identity::Role::ReadOnly],
        Some(DatabaseId::DEFAULT),
        crate::control::security::identity::DatabaseSet::All,
    );
    AuthContext::from_identity(&identity, "s_cdc_rls_test".into())
}

#[test]
fn cached_msgpack_clone_returns_empty_slot() {
    let ev = make_event("INSERT", None, Some(serde_json::json!({"owner_id": "u1"})));
    assert!(ev.new_value_mp.get_or_encode(&ev.new_value).is_some());
    let cloned = ev.clone();
    assert!(!cloned.new_value_mp.is_initialized());
    assert!(!cloned.old_value_mp.is_initialized());
}

#[test]
fn insert_update_delete_rls_filtering() {
    let store = RlsPolicyStore::new();
    let _ = store.create_policy(owner_policy());
    let actor_a = auth_for("u1");
    let actor_b = auth_for("u2");

    let crs = nodedb_crs::CrsContext::builtin_only();
    let ins = std::sync::Arc::new(make_event(
        "INSERT",
        None,
        Some(serde_json::json!({"owner_id": "u1"})),
    ));
    assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &ins).is_some());
    assert!(filter_cdc_event_rls(&store, 1, &actor_b, &crs, &ins).is_none());
    assert!(ins.new_value_mp.is_initialized());

    // UPDATE moving row from u1 -> u2: dropped for u1, old_value nulled for u2.
    let upd = std::sync::Arc::new(make_event(
        "UPDATE",
        Some(serde_json::json!({"owner_id": "u1", "secret": "old"})),
        Some(serde_json::json!({"owner_id": "u2"})),
    ));
    assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &upd).is_none());
    let upd_for_b = filter_cdc_event_rls(&store, 1, &actor_b, &crs, &upd).expect("u2 sees UPDATE");
    assert!(upd_for_b.old_value.is_none());
    assert!(upd_for_b.field_diffs.is_none());
    assert!(upd_for_b.new_value.is_some());

    // DELETE evaluated on old_value.
    let del = std::sync::Arc::new(make_event(
        "DELETE",
        Some(serde_json::json!({"owner_id": "u1"})),
        None,
    ));
    assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &del).is_some());
    assert!(filter_cdc_event_rls(&store, 1, &actor_b, &crs, &del).is_none());

    // DELETE without old_value while RLS active fails closed.
    let del_missing = std::sync::Arc::new(make_event("DELETE", None, None));
    assert!(filter_cdc_event_rls(&store, 1, &actor_a, &crs, &del_missing).is_none());
}
