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

#[test]
fn parse_cancel_live_select_validates_syntax_and_id() {
    assert_eq!(
        parse_cancel_live_select("CANCEL LIVE SELECT 42").unwrap(),
        42
    );
    assert_eq!(
        parse_cancel_live_select("  cancel   live\tselect  7 ; ").unwrap(),
        7
    );
    for bad in [
        "CANCEL LIVE SELECT",
        "CANCEL LIVE SELECT abc",
        "CANCEL LIVE SELECT -1",
        "CANCEL LIVE SELECT 1 2",
        "CANCEL OTHER 1",
    ] {
        let err = parse_cancel_live_select(bad).expect_err("bad syntax must fail");
        assert_eq!(err.sqlstate, "42601", "case: {bad}");
    }
}

#[tokio::test]
async fn handle_cancel_live_select_cancels_one_subscription_and_returns_42704_for_missing() {
    let (_dir, handler, identity) = test_handler_with_user();
    let addr: std::net::SocketAddr = "127.0.0.1:5520".parse().expect("addr");
    let session_id = SessionId::from(addr);
    handler.sessions.ensure_session(addr);

    let sub1 = handler.state.change_stream.subscribe_in_database(
        Some("orders".into()),
        Some(identity.tenant_id),
        DatabaseId::DEFAULT,
    );
    let id1 = sub1.id;
    let sub2 = handler.state.change_stream.subscribe_in_database(
        Some("orders".into()),
        Some(identity.tenant_id),
        DatabaseId::DEFAULT,
    );
    handler
        .sessions
        .add_live_subscription(session_id, "live_orders_1".into(), sub1);
    handler
        .sessions
        .add_live_subscription(session_id, "live_orders_2".into(), sub2);

    let ok = handler
        .handle_cancel_live_select(session_id, &format!("CANCEL LIVE SELECT {id1}"))
        .expect("cancel existing subscription");
    assert!(matches!(ok.as_slice(), [Response::Execution(_)]));
    assert!(handler.sessions.has_live_subscriptions(session_id));

    let missing = handler
        .handle_cancel_live_select(session_id, &format!("CANCEL LIVE SELECT {id1}"))
        .expect_err("cancelling twice must return 42704");
    match missing {
        PgWireError::UserError(info) => assert_eq!(info.code, "42704"),
        other => panic!("expected UserError(42704), got {other:?}"),
    }
}

#[tokio::test]
async fn flush_pending_notifications_delivers_live_and_listen_messages() {
    use std::pin::Pin;
    use std::task::{Context, Poll};

    struct VecSink(Vec<PgWireBackendMessage>);
    impl Sink<PgWireBackendMessage> for VecSink {
        type Error = std::convert::Infallible;
        fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn start_send(
            mut self: Pin<&mut Self>,
            item: PgWireBackendMessage,
        ) -> Result<(), Self::Error> {
            self.0.push(item);
            Ok(())
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
    }

    let (_dir, handler, identity) = test_handler_with_user();
    let owner_id = identity.user_id.to_string();
    install_owner_rls_policy(&handler, identity.tenant_id.as_u64(), "id");
    let addr: std::net::SocketAddr = "127.0.0.1:5521".parse().expect("addr");
    let session_id = SessionId::LegacySocket(addr);
    handler.sessions.ensure_session(addr);

    let responses = handler
        .handle_live_select(&identity, session_id, "LIVE SELECT * FROM orders")
        .await
        .expect("LIVE SELECT admitted");
    assert!(matches!(responses.as_slice(), [Response::Query(_)]));
    publish_order(
        &handler,
        1,
        "o_ext",
        Some(serde_json::json!({ "owner_id": owner_id })),
    );

    handler.sessions.listen_channel(
        session_id,
        DatabaseId::DEFAULT,
        identity.tenant_id,
        "ext_ch",
        &handler.state.notify_bus,
    );
    handler
        .state
        .notify_bus
        .notify(DatabaseId::DEFAULT, identity.tenant_id, "ext_ch", "hello");

    let mut sink = VecSink(Vec::new());
    handler
        .flush_pending_notifications(&mut sink, &identity, session_id)
        .await;

    let channels: Vec<String> = sink
        .0
        .into_iter()
        .filter_map(|m| match m {
            PgWireBackendMessage::NotificationResponse(n) => Some(n.channel),
            _ => None,
        })
        .collect();
    assert!(
        channels.contains(&"live_orders".to_string()),
        "got {channels:?}"
    );
    assert!(channels.contains(&"ext_ch".to_string()), "got {channels:?}");
}
