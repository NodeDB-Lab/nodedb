use super::*;
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};

#[test]
fn lint_always_true() {
    let warnings = lint_predicate(&RlsPredicate::AlwaysTrue);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("tautology"));
}

#[test]
fn lint_static_predicate() {
    let pred = RlsPredicate::Compare {
        field: "status".into(),
        op: CompareOp::Eq,
        value: PredicateValue::Literal(serde_json::json!("active")),
    };
    let warnings = lint_predicate(&pred);
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains("static predicate"));
}

#[test]
fn lint_auth_ref_clean() {
    let pred = RlsPredicate::Compare {
        field: "user_id".into(),
        op: CompareOp::Eq,
        value: PredicateValue::AuthRef("id".into()),
    };
    let warnings = lint_predicate(&pred);
    assert!(warnings.is_empty());
}

#[test]
fn explain_permission_uses_database_qualified_rls_lookup() {
    use std::sync::Arc;

    use nodedb_types::{DatabaseId, TenantId};

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::request_scope::RequestAuthScope;
    use crate::control::security::rls::{PolicyType, RlsPolicy};
    use crate::control::state::SharedState;
    use crate::wal::WalManager;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("explain-db.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");

    let db2 = DatabaseId::new(2);
    let tenant = TenantId::new(1);
    let qualified = nodedb_types::QualifiedCollection::new(db2, "orders")
        .as_str()
        .to_string();
    state
        .rls
        .create_policy(RlsPolicy {
            name: "db2_orders_read".into(),
            collection: qualified,
            display_collection: "orders".into(),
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
        .expect("create policy");

    let caller = AuthenticatedIdentity::new_regular(
        11,
        "alice",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    let scope_db2 =
        RequestAuthScope::for_database(&caller, state.auth_stores(), db2).expect("scope db2");
    let expl_db2 = explain_permission("read", "orders", db2, &caller, scope_db2.auth(), &state);
    let rls_step_db2 = expl_db2
        .steps
        .iter()
        .find(|s| s.check == "rls_policies")
        .expect("rls step");
    assert_eq!(rls_step_db2.result, "1 policies");
    assert_eq!(rls_step_db2.source, "db2_orders_read");

    let scope_default =
        RequestAuthScope::for_database(&caller, state.auth_stores(), DatabaseId::DEFAULT)
            .expect("scope default");
    let expl_default = explain_permission(
        "read",
        "orders",
        DatabaseId::DEFAULT,
        &caller,
        scope_default.auth(),
        &state,
    );
    let rls_step_default = expl_default
        .steps
        .iter()
        .find(|s| s.check == "rls_policies")
        .expect("rls step default");
    assert_eq!(rls_step_default.result, "0 policies");
}
