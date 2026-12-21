use super::*;
use crate::control::change_stream::ChangeOperation;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};
use crate::control::security::rls::types::{PolicyType, RlsPolicy};
use crate::types::{Lsn, TenantId};
use nodedb_types::RowIdentity;

fn test_auth(user_id: u64, username: &str) -> AuthContext {
    let identity = AuthenticatedIdentity::new_regular(
        user_id,
        username,
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    AuthContext::from_identity(&identity, "s_live".into())
}

fn event(doc_id: &str, after: Option<serde_json::Value>) -> ChangeEvent {
    ChangeEvent {
        lsn: Lsn::new(1),
        tenant_id: TenantId::new(1),
        collection: "orders".into(),
        document_id: RowIdentity::from_user_key(doc_id),
        operation: ChangeOperation::Insert,
        timestamp_ms: 1,
        after,
    }
}

#[test]
fn live_event_passes_rls_filters_and_fails_closed() {
    let rls = RlsPolicyStore::new();
    rls.create_policy(RlsPolicy {
        name: "own_orders".into(),
        collection: "orders".into(),
        display_collection: "orders".into(),
        tenant_id: 1,
        policy_type: PolicyType::Read,
        mode: PolicyMode::Permissive,
        on_deny: Default::default(),
        compiled_predicate: Some(RlsPredicate::Compare {
            field: "owner".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("username".into()),
        }),
        enabled: true,
        created_by: "admin".into(),
        created_at: 0,
    })
    .expect("create policy");

    let alice = test_auth(1, "alice");
    let bob = test_auth(2, "bob");
    let crs = nodedb_crs::CrsContext::builtin_only();

    let alice_ev = event("doc-1", Some(serde_json::json!({"owner": "alice"})));
    assert!(live_event_passes_rls(
        &rls, &alice, "orders", &alice_ev, &crs
    ));
    assert!(!live_event_passes_rls(
        &rls, &bob, "orders", &alice_ev, &crs
    ));

    // Fail closed when `after` is None or `document_id` is wildcard "*".
    let no_after = event("doc-2", None);
    assert!(!live_event_passes_rls(
        &rls, &alice, "orders", &no_after, &crs
    ));
    let wildcard = event("*", Some(serde_json::json!({"owner": "alice"})));
    assert!(!live_event_passes_rls(
        &rls, &alice, "orders", &wildcard, &crs
    ));
}
