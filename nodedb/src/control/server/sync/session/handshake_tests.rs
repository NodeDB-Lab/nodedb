use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::sync::wire::{
    DeltaPushMsg, DeltaRejectMsg, HandshakeAckMsg, HandshakeMsg, SYNC_WIRE_VERSION, SyncFrame,
    SyncMessageType, SyncWireVersionMismatch,
};

use crate::bridge::dispatch::Dispatcher;
use crate::control::server::sync::session::state::SyncSession;
use crate::control::server::sync::wire::CompensationHint;
use crate::control::state::SharedState;
use crate::control::sync_producer::registry::SyncProducerRegistry;
use crate::wal::WalManager;

fn make_handshake(wire_version: u16) -> HandshakeMsg {
    HandshakeMsg {
        jwt_token: String::new(),
        vector_clock: HashMap::new(),
        subscribed_shapes: Vec::new(),
        client_version: "test".into(),
        lite_id: String::new(),
        epoch: 0,
        wire_version,
        last_server_watermark: 0,
    }
}

fn trust_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("sync-trust.wal")).expect("open WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    state
        .credentials
        .bootstrap_trust_superuser("nodedb")
        .expect("bootstrap trust superuser");
    (state, dir)
}

#[tokio::test]
async fn handshake_rejects_invalid_jwt() {
    let mut session = SyncSession::new("test-session-1".into());

    let msg = HandshakeMsg {
        jwt_token: "invalid.token.here".into(),
        vector_clock: HashMap::new(),
        subscribed_shapes: vec![],
        client_version: "0.1".into(),
        lite_id: String::new(),
        epoch: 0,
        wire_version: SYNC_WIRE_VERSION,
        last_server_watermark: 0,
    };

    let response = session
        .handle_handshake(&msg, HashMap::new(), None)
        .await
        .expect("handshake response");
    assert_eq!(response.msg_type, SyncMessageType::HandshakeAck);

    let ack: HandshakeAckMsg = response.decode_body().unwrap();
    assert!(!ack.success);
    assert!(ack.error.is_some());
    assert!(!session.authenticated);
}

/// A lockdown refuses a handshake that is not a superuser's before the
/// session binds or moves fencing state. A superuser still binds.
#[test]
fn a_lockdown_refuses_the_handshake_of_a_regular_user() {
    use crate::control::security::identity::{AuthMethod, Role};
    let (state, _dir) = trust_state();
    state
        .credentials
        .create_user(
            "alice",
            "pw",
            crate::types::TenantId::new(1),
            vec![Role::ReadWrite],
        )
        .expect("create alice");
    let alice = state
        .credentials
        .to_identity("alice", AuthMethod::CleartextPassword)
        .expect("alice identity");

    let mut open = SyncSession::new("open".into());
    open.identity = Some(alice.clone());
    open.bind_identity(Some(&state))
        .expect("a regular user binds while the node is open");

    state.emergency.lockdown("drill");
    let mut session = SyncSession::new("locked".into());
    session.identity = Some(alice);
    assert!(session.bind_identity(Some(&state)).is_err());
    assert!(session.binding.is_none());

    let superuser = crate::control::server::session_auth::configured_trust_identity(&state)
        .expect("trust superuser");
    assert!(superuser.is_superuser);
    session.identity = Some(superuser);
    session
        .bind_identity(Some(&state))
        .expect("a superuser binds during a lockdown");
}

/// A killed or refused bind reaches the client as a failed handshake, with
/// no success ack in front of it.
#[tokio::test]
async fn a_refused_bind_fails_the_handshake() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("sync-cap.wal")).expect("open WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let auth_config = crate::config::auth::AuthConfig::default();
    let state = SharedState::open(
        crate::control::state::DataPlaneHandles {
            dispatcher,
            quiesce: crate::bridge::quiesce::CollectionQuiesce::new(),
            array_catalog: crate::control::array_catalog::ArrayCatalog::handle(),
            system_metrics: Arc::new(crate::control::metrics::SystemMetrics::new()),
        },
        wal,
        &dir.path().join("system.redb"),
        crate::control::state::OpenConfig {
            max_active_sessions: 1,
            ..crate::control::state::OpenConfig::strict(&auth_config)
        },
        nodedb_types::config::TuningConfig::default(),
        false,
        crate::data::executor::core_loop::test_governor(),
    )
    .expect("open state");
    state
        .credentials
        .bootstrap_trust_superuser("nodedb")
        .expect("bootstrap trust superuser");
    let msg = make_handshake(SYNC_WIRE_VERSION);
    let mut first = SyncSession::new("first".into());
    let accepted: HandshakeAckMsg = first
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode ack");
    assert!(accepted.success, "{:?}", accepted.error);

    let mut second = SyncSession::new("second".into());
    let refused: HandshakeAckMsg = second
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode ack");

    assert!(!refused.success);
    assert!(!refused.fork_detected, "the client retries a refused bind");
    assert!(!second.authenticated);
    assert!(second.binding.is_none());
}

#[tokio::test]
async fn max_connections_per_user_refuses_a_second_sync_session_for_same_user() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let auth_config = crate::config::auth::AuthConfig {
        mode: crate::config::auth::AuthMode::Trust,
        max_connections_per_user: 1,
        ..Default::default()
    };
    let state = SharedState::open(
        crate::control::state::DataPlaneHandles {
            dispatcher,
            quiesce: crate::bridge::quiesce::CollectionQuiesce::new(),
            array_catalog: crate::control::array_catalog::ArrayCatalog::handle(),
            system_metrics: Arc::new(crate::control::metrics::SystemMetrics::new()),
        },
        wal,
        &dir.path().join("system.redb"),
        crate::control::state::OpenConfig::strict(&auth_config),
        nodedb_types::config::TuningConfig::default(),
        false,
        crate::data::executor::core_loop::test_governor(),
    )
    .expect("open state");
    state
        .credentials
        .bootstrap_trust_superuser("nodedb")
        .expect("bootstrap trust superuser");
    let msg = make_handshake(SYNC_WIRE_VERSION);
    let mut first = SyncSession::new("sync-1".into());
    let accepted: HandshakeAckMsg = first
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode ack");
    assert!(accepted.success, "{:?}", accepted.error);

    let mut second = SyncSession::new("sync-2".into());
    let refused: HandshakeAckMsg = second
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode ack");
    assert!(!refused.success);
    assert!(!second.authenticated);
    assert!(second.binding.is_none());
}

#[tokio::test]
async fn empty_token_uses_configured_durable_trust_identity() {
    let (state, _dir) = trust_state();
    let mut session = SyncSession::new("test-session".into());
    let msg = make_handshake(SYNC_WIRE_VERSION);

    let frame = session
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response");
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(ack.success, "configured trust handshake should succeed");
    let identity = session.identity.expect("durable trust identity");
    assert_eq!(identity.username, "nodedb");
    assert_ne!(identity.user_id, 0);
    assert!(identity.is_superuser);
}

/// An accepted handshake queues a `CollectionPurged` for each held
/// collection purged past the client's watermark, and nothing for a
/// collection it does not hold.
#[tokio::test]
async fn a_reconnect_queues_the_purges_it_missed() {
    use crate::control::security::catalog::collection_purge_log::{
        CollectionPurge, StoredPurgeRecord,
    };
    use nodedb_types::sync::wire::CollectionPurgedMsg;

    let (state, _dir) = trust_state();
    let mut probe = SyncSession::new("probe".into());
    let ack: HandshakeAckMsg = probe
        .handle_handshake(
            &make_handshake(SYNC_WIRE_VERSION),
            HashMap::new(),
            Some(&state),
        )
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode handshake ack");
    assert!(ack.success);
    assert!(probe.purge_catch_up.is_empty(), "nothing is held");
    let tenant_id = probe.tenant_id.expect("tenant").as_u64();
    let database_id = probe.database_id().as_u64();
    state
        .credentials
        .catalog()
        .record_collection_purge(&CollectionPurge {
            database_id,
            tenant_id,
            purge_index: 3,
            name: "orders".into(),
            record: StoredPurgeRecord {
                incarnation: nodedb_types::Hlc::new(9, 0),
                purged_at_ms: 1,
            },
        })
        .expect("record purge");

    let mut holding = make_handshake(SYNC_WIRE_VERSION);
    holding.vector_clock.insert("orders".into(), HashMap::new());
    let mut session = SyncSession::new("holder".into());
    let ack: HandshakeAckMsg = session
        .handle_handshake(&holding, HashMap::new(), Some(&state))
        .await
        .expect("handshake response")
        .decode_body()
        .expect("decode handshake ack");
    assert!(ack.success);
    assert_eq!(session.purge_catch_up.len(), 1);
    let purge: CollectionPurgedMsg = session.purge_catch_up[0]
        .decode_body()
        .expect("decode purge");
    assert_eq!(purge.name, "orders");
    assert_eq!(purge.purge_index, 3);
    assert_eq!(purge.incarnation, nodedb_types::Hlc::new(9, 0));

    let mut other = make_handshake(SYNC_WIRE_VERSION);
    other.vector_clock.insert("users".into(), HashMap::new());
    let mut bystander = SyncSession::new("bystander".into());
    bystander
        .handle_handshake(&other, HashMap::new(), Some(&state))
        .await
        .expect("handshake response");
    assert!(bystander.purge_catch_up.is_empty());
}

/// The accept-time TCP peer address (`handle_sync_session` sets
/// `session.device_metadata.remote_addr` once, before any frame is
/// processed) must survive a successful handshake. Without this, the IP
/// half of `check_blacklist_and_status` goes silently inert for every
/// delta a session pushes after authenticating.
#[tokio::test]
async fn successful_handshake_preserves_accept_time_remote_addr() {
    let (state, _dir) = trust_state();
    let mut session = SyncSession::new("test-session".into());
    session.device_metadata.remote_addr = "203.0.113.9:4433".into();
    let msg = make_handshake(SYNC_WIRE_VERSION);

    let frame = session
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response");
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(ack.success, "configured trust handshake should succeed");
    assert_eq!(
        session.device_metadata.remote_addr, "203.0.113.9:4433",
        "a successful handshake must not wipe the real accept-time peer address"
    );
}

#[tokio::test]
async fn empty_token_without_configured_identity_fails_closed() {
    let mut session = SyncSession::new("test-session".into());
    let msg = make_handshake(SYNC_WIRE_VERSION);

    let frame = session
        .handle_handshake(&msg, HashMap::new(), None)
        .await
        .expect("handshake response");
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(!ack.success);
    assert!(!session.authenticated);
    assert!(session.identity.is_none());
}

/// A deployment with no `[auth.jwt]` provider cannot verify a presented
/// credential. The token must be refused outright — never accepted, and
/// never quietly downgraded to the configured trust identity, which the
/// empty-token branch above will otherwise hand out.
#[tokio::test]
async fn presented_token_without_jwks_registry_is_refused() {
    let (state, _dir) = trust_state();
    assert!(
        state.jwks_registry.is_none(),
        "this fixture must have no JWT verifier for the refusal to be meaningful"
    );
    let mut session = SyncSession::new("test-session".into());
    let mut msg = make_handshake(SYNC_WIRE_VERSION);
    // Synthetic fixture token, not a credential.
    msg.jwt_token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.c2ln".into(); // gitleaks:allow

    let frame = session
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response");
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(
        !ack.success,
        "an unverifiable bearer token authenticated the sync session"
    );
    assert!(!session.authenticated);
    assert!(session.identity.is_none());
    assert!(session.tenant_id.is_none());
}

/// The same refusal without any `SharedState`: there is no verifier at
/// all, so the token cannot be authenticated.
#[tokio::test]
async fn presented_token_without_shared_state_is_refused() {
    let mut session = SyncSession::new("test-session".into());
    let mut msg = make_handshake(SYNC_WIRE_VERSION);
    // Synthetic fixture token, not a credential.
    msg.jwt_token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.c2ln".into(); // gitleaks:allow

    let frame = session
        .handle_handshake(&msg, HashMap::new(), None)
        .await
        .expect("handshake response");
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(!ack.success);
    assert!(!session.authenticated);
    assert!(session.identity.is_none());
}

#[tokio::test]
async fn handshake_rejects_wire_version_zero() {
    let mut session = SyncSession::new("test-session".into());
    let msg = make_handshake(0);

    let frame = session
        .handle_handshake(&msg, HashMap::new(), None)
        .await
        .expect("should return a frame");

    let ack: HandshakeAckMsg = frame.decode_body().expect("should decode HandshakeAckMsg");
    assert!(
        !ack.success,
        "wire_version=0 must be rejected, got success=true"
    );
    let error = ack.error.expect("error message must be present");
    assert!(
        error.contains("wire version") || error.contains("incompatible"),
        "error message should mention wire version, got: {error}"
    );
}

/// A client of another sync layout sends another version. The server
/// refuses it at the handshake, before any delta frame: the ack
/// carries the server's version, so the client reads the refusal as the
/// typed mismatch, and the session stays unauthenticated even where a
/// trust identity is configured.
#[tokio::test]
async fn handshake_refuses_a_client_of_another_sync_layout() {
    let (state, _dir) = trust_state();
    let mut session = SyncSession::new("other-layout-session".into());
    let msg = make_handshake(SYNC_WIRE_VERSION + 1);

    let frame = session
        .handle_handshake(&msg, HashMap::new(), Some(&state))
        .await
        .expect("handshake response");
    assert_eq!(frame.msg_type, SyncMessageType::HandshakeAck);
    let ack: HandshakeAckMsg = frame.decode_body().expect("decode handshake ack");

    assert!(!ack.success);
    assert_eq!(ack.server_wire_version, SYNC_WIRE_VERSION);
    let expected = SyncWireVersionMismatch {
        client: SYNC_WIRE_VERSION + 1,
        server: SYNC_WIRE_VERSION,
    };
    assert_eq!(msg.check_wire_version(), Err(expected));
    let error = ack.error.expect("the refusal names its reason");
    assert!(error.contains(&expected.to_string()), "{error}");
    assert!(!session.authenticated);
    assert!(session.identity.is_none());
}

#[tokio::test]
async fn malformed_handshake_clears_binding_and_denies_following_delta() {
    let (shared, _dir) = trust_state();
    let mut session = SyncSession::new("malformed-handshake-session".into());

    // Establish a real production-backed identity, then stage the
    // identity-bound state a prior authenticated Lite handshake can hold.
    let valid_handshake = make_handshake(SYNC_WIRE_VERSION);
    let valid_frame = session
        .handle_handshake(&valid_handshake, HashMap::new(), Some(&shared))
        .await
        .expect("valid handshake response");
    let valid_ack: HandshakeAckMsg = valid_frame.decode_body().expect("decode valid ack");
    assert!(valid_ack.success);
    assert!(session.authenticated);
    assert!(session.identity.is_some());

    session
        .client_clock
        .insert("orders".into(), HashMap::from([("peer-1".into(), 4)]));
    session.server_clock.insert("orders".into(), 8);
    session.subscribed_shapes.push("orders-shape".into());
    session.client_watermark = 8;
    session.producer_id = 42;
    session.accepted_epoch = 7;
    session.delta_signing_key = Some([9; 32]);
    session.device_metadata.remote_addr = "127.0.0.1:1234".into();
    session.device_metadata.peer_id = 99;
    session.announced_collections.insert("orders".into());

    // Round-trip through the framing codec so this is a CRC-valid
    // Handshake frame whose MessagePack body has the wrong shape.
    let malformed_wire = SyncFrame::try_encode(
        SyncMessageType::Handshake,
        &"not a handshake message".to_string(),
    )
    .expect("encode malformed handshake body")
    .to_bytes();
    let malformed_frame =
        SyncFrame::from_bytes(&malformed_wire).expect("CRC-valid malformed handshake frame");
    let response = session
        .process_frame(
            &malformed_frame,
            Some(&shared.rls),
            None,
            None,
            Some(&shared),
        )
        .await
        .expect("process_frame")
        .expect("malformed handshake rejection");

    assert_eq!(response.msg_type, SyncMessageType::HandshakeAck);
    let ack: HandshakeAckMsg = response.decode_body().expect("decode malformed ack");
    assert!(!ack.success);
    assert!(!ack.fork_detected);
    assert_eq!(ack.error.as_deref(), Some("malformed handshake"));
    assert!(!session.authenticated);
    assert!(session.tenant_id.is_none());
    assert!(session.username.is_none());
    assert!(session.identity.is_none());
    assert!(session.client_clock.is_empty());
    assert!(session.server_clock.is_empty());
    assert!(session.subscribed_shapes.is_empty());
    assert_eq!(session.client_watermark, 0);
    assert_eq!(session.producer_id, 0);
    assert_eq!(session.accepted_epoch, 0);
    assert!(session.delta_signing_key.is_none());
    assert!(session.device_metadata.client_version.is_empty());
    assert_eq!(session.device_metadata.peer_id, 0);
    // The connection's peer address is not handshake binding state and
    // deliberately survives, so the IP blacklist check keeps working on
    // the rest of the connection.
    assert_eq!(session.device_metadata.remote_addr, "127.0.0.1:1234");
    assert!(session.announced_collections.is_empty());

    let delta_bytes = nodedb_types::json_to_msgpack(&serde_json::json!({"status": "active"}))
        .expect("encode valid delta");
    let delta = DeltaPushMsg {
        collection: "orders".into(),
        document_id: "order-1".into(),
        checksum: crc32c::crc32c(&delta_bytes),
        delta: delta_bytes,
        peer_id: 1,
        mutation_id: 17,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 42,
        epoch: 7,
        seq: 1,
    };
    let delta_frame =
        SyncFrame::try_encode(SyncMessageType::DeltaPush, &delta).expect("encode delta frame");
    let response = session
        .process_frame(&delta_frame, Some(&shared.rls), None, None, Some(&shared))
        .await
        .expect("process_frame")
        .expect("permission denial response");
    assert_eq!(response.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = response.decode_body().expect("decode delta rejection");
    assert_eq!(
        reject.compensation,
        Some(CompensationHint::PermissionDenied)
    );
    assert_eq!(session.mutations_processed, 0);
}

/// A Lite handshake proposes its producer registration and epoch fence
/// through the metadata group and blocks on the commit, so the test runs
/// on a one-node cluster with a multi-thread runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_lite_rehandshake_clears_trust_binding_before_delta_dispatch() {
    // The registry shares the credential store's catalog, as boot wires it.
    let cluster = crate::control::cluster::test_one_node::boot_with(|state| {
        let catalog = Arc::new(state.credentials.catalog().clone());
        state.producer_registry = Some(Arc::new(
            SyncProducerRegistry::open(catalog).expect("open producer registry"),
        ));
    })
    .await;
    let shared = Arc::clone(&cluster.state);
    shared
        .credentials
        .bootstrap_trust_superuser("nodedb")
        .expect("bootstrap trust superuser");

    let mut high_epoch_session = SyncSession::new("high-epoch-session".into());
    // Stamped once at accept time, as `handle_sync_session` does.
    high_epoch_session.device_metadata.remote_addr = "203.0.113.12:6666".into();
    let mut high_epoch_msg = make_handshake(SYNC_WIRE_VERSION);
    high_epoch_msg.lite_id = "fenced-lite-id".into();
    high_epoch_msg.epoch = 9;
    let high_epoch_frame = high_epoch_session
        .handle_handshake(&high_epoch_msg, HashMap::new(), Some(&shared))
        .await
        .expect("high epoch handshake response");
    let high_epoch_ack: HandshakeAckMsg = high_epoch_frame.decode_body().expect("decode ack");
    assert!(high_epoch_ack.success, "higher epoch must be accepted");
    assert!(high_epoch_session.authenticated);
    assert_ne!(high_epoch_session.producer_id, 0);
    assert_eq!(high_epoch_session.accepted_epoch, 9);

    // Seed identity-bound state that a prior successful handshake can
    // accumulate. The next handshake attempt must not retain any of it.
    high_epoch_session
        .client_clock
        .insert("orders".into(), HashMap::from([("peer-1".into(), 4)]));
    high_epoch_session.server_clock.insert("orders".into(), 8);
    high_epoch_session
        .subscribed_shapes
        .push("orders-shape".into());
    high_epoch_session.client_watermark = 8;
    high_epoch_session
        .announced_collections
        .insert("orders".into());

    // This new handshake attempt stages the configured trust identity
    // before the registry discovers that this LiteId's epoch is stale.
    let mut stale_msg = make_handshake(SYNC_WIRE_VERSION);
    stale_msg.lite_id = "fenced-lite-id".into();
    stale_msg.epoch = 3;
    let stale_frame = high_epoch_session
        .handle_handshake(&stale_msg, HashMap::new(), Some(&shared))
        .await
        .expect("stale handshake response");
    let stale_ack: HandshakeAckMsg = stale_frame.decode_body().expect("decode stale ack");

    assert!(!stale_ack.success);
    assert!(stale_ack.fork_detected);
    assert!(!high_epoch_session.authenticated);
    assert!(high_epoch_session.tenant_id.is_none());
    assert!(high_epoch_session.username.is_none());
    assert!(high_epoch_session.identity.is_none());
    assert!(high_epoch_session.client_clock.is_empty());
    assert!(high_epoch_session.server_clock.is_empty());
    assert!(high_epoch_session.subscribed_shapes.is_empty());
    assert_eq!(high_epoch_session.client_watermark, 0);
    assert_eq!(high_epoch_session.producer_id, 0);
    assert_eq!(high_epoch_session.accepted_epoch, 0);
    assert!(high_epoch_session.delta_signing_key.is_none());
    assert!(high_epoch_session.device_metadata.client_version.is_empty());
    assert_eq!(high_epoch_session.device_metadata.peer_id, 0);
    // Connection-level, not binding-level: survives a rejected handshake.
    assert_eq!(
        high_epoch_session.device_metadata.remote_addr,
        "203.0.113.12:6666"
    );
    assert!(high_epoch_session.announced_collections.is_empty());

    // The configured trust identity is a superuser, so this will be
    // authorized and provisionally ACKed if the stale handshake retained
    // its staged identity. The production dispatch gate must deny it.
    let delta_bytes = nodedb_types::json_to_msgpack(&serde_json::json!({"status": "active"}))
        .expect("encode valid delta");
    let delta = DeltaPushMsg {
        collection: "orders".into(),
        document_id: "order-1".into(),
        checksum: crc32c::crc32c(&delta_bytes),
        delta: delta_bytes,
        peer_id: 1,
        mutation_id: 17,
        device_id: 0,
        delta_signature: [0; 32],
        collection_incarnation: nodedb_types::Hlc::ZERO,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
    };
    let delta_frame =
        SyncFrame::try_encode(SyncMessageType::DeltaPush, &delta).expect("encode delta frame");
    let response = high_epoch_session
        .process_frame(&delta_frame, Some(&shared.rls), None, None, Some(&shared))
        .await
        .expect("process_frame")
        .expect("permission denial response");
    assert_eq!(response.msg_type, SyncMessageType::DeltaReject);
    let reject: DeltaRejectMsg = response.decode_body().expect("decode delta rejection");
    assert_eq!(
        reject.compensation,
        Some(CompensationHint::PermissionDenied)
    );
    assert_eq!(high_epoch_session.mutations_processed, 0);
    cluster.shutdown().await;
}
