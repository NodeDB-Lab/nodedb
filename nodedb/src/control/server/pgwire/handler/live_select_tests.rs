use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::config::auth::AuthMode;
use crate::control::change_stream::{ChangeEvent, ChangeOperation};
use crate::control::security::apikey::CreateKeyParams;
use crate::control::security::blacklist::store::user_entry_id;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, Lsn, TenantId};
use crate::wal::WalManager;
use nodedb_types::RowIdentity;

fn test_handler_with_user() -> (tempfile::TempDir, NodeDbPgHandler, AuthenticatedIdentity) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    let tenant = TenantId::new(1);
    let user_id = state
        .credentials
        .create_service_account(
            "live-rls-user",
            tenant,
            vec![Role::ReadOnly],
            vec![DatabaseId::DEFAULT],
        )
        .expect("create service account");
    let token = state
        .api_keys
        .create_key(
            CreateKeyParams {
                username: "live-rls-user",
                user_id,
                tenant_id: tenant,
                expires_secs: 0,
                scope: vec![],
                accessible_databases: vec![DatabaseId::DEFAULT],
            },
            Some(state.credentials.catalog()),
        )
        .expect("create api key");
    let key_record = state.api_keys.verify_key(&token).expect("api key record");
    let identity = state.api_keys.to_identity(
        &key_record,
        vec![Role::ReadOnly],
        false,
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    (dir, NodeDbPgHandler::new(state, AuthMode::Trust), identity)
}

fn install_owner_rls_policy(handler: &NodeDbPgHandler, tenant_id: u64, auth_field: &str) {
    handler
        .state
        .rls
        .create_policy(RlsPolicy {
            name: "own_orders".into(),
            collection: "orders".into(),
            display_collection: "orders".into(),
            tenant_id,
            policy_type: PolicyType::Read,
            mode: PolicyMode::Permissive,
            on_deny: Default::default(),
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner_id".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef(auth_field.into()),
            }),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create RLS policy");
}

fn publish_order(
    handler: &NodeDbPgHandler,
    lsn: u64,
    doc_id: &str,
    after: Option<serde_json::Value>,
) {
    handler.state.change_stream.settle_entry(
        lsn,
        lsn,
        DatabaseId::DEFAULT,
        vec![ChangeEvent {
            lsn: Lsn::new(lsn),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key(doc_id),
            operation: ChangeOperation::Insert,
            timestamp_ms: lsn,
            after,
        }],
    );
}

#[tokio::test]
async fn live_select_admits_rls_and_filters_frames_with_auth_sub() {
    let (_dir, handler, identity) = test_handler_with_user();
    let owner_id = identity.user_id.to_string();
    install_owner_rls_policy(&handler, identity.tenant_id.as_u64(), "sub");

    let addr: std::net::SocketAddr = "127.0.0.1:5101".parse().expect("parse addr");
    let session_id = SessionId::LegacySocket(addr);
    handler.sessions.ensure_session(addr);

    let responses = handler
        .handle_live_select(&identity, session_id, "LIVE SELECT * FROM orders")
        .await
        .expect("RLS-protected LIVE SELECT must be admitted");
    assert!(
        matches!(responses.as_slice(), [Response::Query(_)]),
        "expected Query response for active subscription"
    );
    assert!(handler.sessions.has_live_subscriptions(session_id));

    publish_order(
        &handler,
        1,
        "o_mine",
        Some(serde_json::json!({ "owner_id": owner_id })),
    );
    publish_order(
        &handler,
        2,
        "o_other",
        Some(serde_json::json!({ "owner_id": "999999" })),
    );
    publish_order(&handler, 3, "o_empty", None);

    let (notifications, halted) = handler
        .drain_authorized_live_notifications(&identity, session_id)
        .await;
    assert!(halted.is_empty(), "active identity must not halt feed");
    assert_eq!(notifications.len(), 1, "only matching row should deliver");
    assert_eq!(notifications[0].0, "live_orders");
    assert!(
        notifications[0].1.starts_with("INSERT:o_mine;cursor="),
        "unexpected payload: {}",
        notifications[0].1
    );
}

#[tokio::test]
async fn live_select_halts_and_drops_buffered_events_on_revocation() {
    let (_dir, handler, identity) = test_handler_with_user();
    let owner_id = identity.user_id.to_string();
    install_owner_rls_policy(&handler, identity.tenant_id.as_u64(), "id");

    let addr: std::net::SocketAddr = "127.0.0.1:5102".parse().expect("parse addr");
    let session_id = SessionId::LegacySocket(addr);
    handler.sessions.ensure_session(addr);

    let responses = handler
        .handle_live_select(&identity, session_id, "LIVE SELECT * FROM orders")
        .await
        .expect("RLS-protected LIVE SELECT must be admitted");
    assert!(matches!(responses.as_slice(), [Response::Query(_)]));

    publish_order(
        &handler,
        1,
        "o_secret",
        Some(serde_json::json!({ "owner_id": owner_id })),
    );

    let entry_id = user_entry_id(identity.user_id, &identity.username);
    handler
        .state
        .blacklist
        .blacklist_user(&entry_id, "revoked", "admin", 0)
        .expect("blacklist user");

    let (notifications, halted) = handler
        .drain_authorized_live_notifications(&identity, session_id)
        .await;
    assert!(
        notifications.is_empty(),
        "revoked identity must not receive buffered events"
    );
    assert_eq!(halted, vec!["live_orders".to_string()]);
    assert!(!handler.sessions.has_live_subscriptions(session_id));
}
