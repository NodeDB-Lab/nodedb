use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::metering::quota::QuotaManager;
use crate::control::security::request_scope::AuthStores;
use crate::control::security::scope::grant::ScopeGrantStore;
use crate::types::TenantId;

use super::*;

/// RESP deliberately pins every dispatch to `DatabaseId::DEFAULT` (the
/// protocol has no session/database selector). `$auth.database_id` must
/// be pinned to that same `DatabaseId::DEFAULT`, not resolved from
/// `build_auth_context(identity)`, which stamps `identity.default_database`
/// — resolving it that way gives a user whose default database is not
/// DEFAULT a task/RLS database mismatch. This test uses an
/// identity whose `default_database` is deliberately NOT
/// `DatabaseId::DEFAULT` and asserts both halves of the resolved scope
/// still land on DEFAULT and agree with each other. It fails if
/// `resp_auth_scope` (or its inlined equivalent) goes back to resolving
/// `$auth.database_id` from `identity.default_database` instead of the
/// pinned `database_id` argument.
#[test]
fn resp_scope_pins_default_database_regardless_of_identity_default() {
    let mut identity = AuthenticatedIdentity::new_regular(
        1,
        "resp-user",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    identity.default_database = Some(DatabaseId::new(42));
    assert_ne!(identity.default_database, Some(DatabaseId::DEFAULT));

    let grants = ScopeGrantStore::new();
    let quotas = QuotaManager::new();

    let scorer = crate::control::security::risk::RiskScorer::default();
    let scope = resp_auth_scope(
        &identity,
        AuthStores::new(&grants, &quotas, &scorer),
        DatabaseId::DEFAULT,
        "127.0.0.1:6379",
    )
    .expect("resolve RESP scope");

    assert_eq!(scope.scope().database_id(), DatabaseId::DEFAULT);
    assert_eq!(scope.scope().auth().database_id, Some(DatabaseId::DEFAULT));
}

/// RESP threads `session.peer_addr` (set at connection accept, see
/// `listener::handle_connection`) into `check_request_admission`, so a
/// `BLACKLIST IP` entry that matches the connection's real remote
/// address must reject the request — this is the regression that a
/// hardcoded `""` peer address made silently inert.
#[tokio::test]
async fn blacklisted_peer_ip_rejects_resp_dispatch() {
    use crate::bridge::dispatch::Dispatcher;
    use crate::wal::WalManager;
    use nodedb_physical::physical_plan::KvOp;

    let dir = tempfile::tempdir().expect("create test directory");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    state
        .blacklist
        .blacklist_ip("10.0.0.0/8", "test ip ban", "admin", 0)
        .expect("blacklist CIDR range");

    let identity = AuthenticatedIdentity::new_regular(
        1,
        "resp-user",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    let mut session = RespSession {
        peer_addr: "10.1.2.3:54321".into(),
        ..RespSession::default()
    };
    session.identity = Some(identity);

    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::DEFAULT,
            &session.collection,
        ),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let vshard =
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, &session.collection).vshard();

    let result = authorize_resp_task(
        &state,
        &session,
        plan,
        vshard,
        DatabaseId::DEFAULT,
        "kv_get",
    )
    .await;
    assert!(
        result.is_err(),
        "a RESP session whose real peer address falls inside a blacklisted CIDR range \
         must be rejected"
    );
}

/// A RESP write to a database with a sync mirror answers the typed timeout
/// once the link confirms nothing. The write stays committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn kv_write_waits_for_a_sync_mirror() {
    use nodedb_physical::physical_plan::KvOp;
    use nodedb_types::{MirrorMode, MirrorPin, MirrorPinState};

    let cluster = crate::control::cluster::test_one_node::boot_with(|state| {
        state.tuning.mirror.sync_timeout_ms = 200;
    })
    .await;
    cluster.state.mirror.pins.apply(&MirrorPin {
        link_id: 1,
        client: "resp-test".to_string(),
        database: DatabaseId::DEFAULT.as_u64(),
        positions: Vec::new(),
        acked_ms: 0,
        state: MirrorPinState::Live,
        mode: MirrorMode::Sync,
        acked_ordinal: 1,
    });
    let session = resp_session_with_identity(regular_identity(4));
    let plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::DEFAULT,
            &session.collection,
        ),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });

    let error = dispatch_kv_write(&cluster.state, &session, plan)
        .await
        .expect_err("a stopped sync mirror confirms nothing");

    assert!(
        matches!(error, crate::Error::MirrorSyncTimeout { .. }),
        "{error:?}"
    );
    cluster.shutdown().await;
}

/// A booted one-node cluster with metering on. `metering_config` has no
/// live-mutation path, so it is set before the state is shared.
async fn metered_cluster() -> crate::control::cluster::test_one_node::OneNodeCluster {
    crate::control::cluster::test_one_node::boot_with(|state| {
        state.metering_config.enabled = true;
    })
    .await
}

fn resp_session_with_identity(identity: AuthenticatedIdentity) -> RespSession {
    let mut session = RespSession {
        collection: "widgets".into(),
        ..RespSession::default()
    };
    session.identity = Some(identity);
    session
}

fn regular_identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "resp-user",
        TenantId::new(1),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn kv_get_plan(collection: &str) -> PhysicalPlan {
    use nodedb_physical::physical_plan::KvOp;
    PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

/// A successful RESP KV dispatch records exactly one usage event,
/// attributed to the RESP session's selected collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_kv_dispatch_records_one_event_for_session_collection() {
    let cluster = metered_cluster().await;
    let session = resp_session_with_identity(regular_identity(1));
    let plan = kv_get_plan(&session.collection);

    let result = dispatch_kv(&cluster.state, &session, plan).await;

    assert!(result.is_ok(), "RESP KV dispatch must succeed: {result:?}");
    let events = cluster.state.usage_counter.drain();
    assert_eq!(
        events.len(),
        1,
        "exactly one usage event per dispatched task"
    );
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
    cluster.shutdown().await;
}

/// A denied RESP dispatch — rejected before reaching the Data Plane —
/// performed no billable work and must record nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn denied_kv_dispatch_records_nothing() {
    let cluster = metered_cluster().await;
    cluster
        .state
        .blacklist
        .blacklist_ip("10.0.0.0/8", "test ip ban", "admin", 0)
        .expect("blacklist CIDR range");
    let mut session = resp_session_with_identity(regular_identity(2));
    session.peer_addr = "10.1.2.3:54321".into();
    let plan = kv_get_plan(&session.collection);

    let result = dispatch_kv(&cluster.state, &session, plan).await;

    assert!(result.is_err(), "a blacklisted peer must be denied");
    assert_eq!(cluster.state.usage_counter.total_tokens(), 0);
    cluster.shutdown().await;
}

/// Metering disabled (the default) records nothing on a successful RESP
/// dispatch — proves this change is inert for the existing RESP suite.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metering_disabled_by_default_records_nothing_on_resp_success() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    assert!(
        !cluster.state.metering_config.enabled,
        "default config is disabled"
    );
    let session = resp_session_with_identity(regular_identity(3));
    let plan = kv_get_plan(&session.collection);

    let result = dispatch_kv(&cluster.state, &session, plan).await;

    assert!(
        result.is_ok(),
        "dispatch must still succeed with metering disabled: {result:?}"
    );
    assert_eq!(cluster.state.usage_counter.total_tokens(), 0);
    cluster.shutdown().await;
}
