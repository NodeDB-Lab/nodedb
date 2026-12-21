use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::server::sync::presence::SessionSender;
use crate::control::server::sync::shape::definition::{ShapeDefinition, ShapeScope, ShapeType};
use crate::control::shutdown::{ShutdownPhase, ShutdownWatch};
use crate::event::crdt_sync::types::DeliveryConfig;
use crate::wal::WalManager;

/// Binding to an address that's already occupied must surface as `Err`,
/// not panic or silently succeed — this is the behavior `bind_listeners`
/// relies on to fail boot on a sync port conflict instead of logging a
/// non-fatal warning and coming up sync-less.
#[tokio::test]
async fn bind_sync_listener_returns_err_on_occupied_port() {
    // Reserve an ephemeral port via a real listener so we know it's taken.
    let occupied = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("bind ephemeral listener to reserve a port");
    let addr = occupied
        .local_addr()
        .expect("local addr of reserved listener");

    let result = bind_sync_listener(addr).await;

    assert!(
        result.is_err(),
        "expected bind_sync_listener to return Err when the address is already bound"
    );
}

/// `start_sync_listener` must propagate the same bind failure — it is the
/// path tests and tools use, and it must not diverge from the boot path.
#[tokio::test]
async fn start_sync_listener_returns_err_on_occupied_port() {
    let occupied = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("bind ephemeral listener to reserve a port");
    let addr = occupied
        .local_addr()
        .expect("local addr of reserved listener");

    let cfg = SyncListenerConfig {
        listen_addr: addr,
        ..Default::default()
    };

    let (bus, _) = ShutdownBus::new(Arc::new(ShutdownWatch::new()));
    assert!(
        start_sync_listener(cfg, None, bus).await.is_err(),
        "expected start_sync_listener to return Err when the address is already bound"
    );
}

/// The default must not be an implicit all-interfaces bind: production
/// always sets `listen_addr` from `ServerConfig::sync_addr()`, so anything
/// falling back to `Default` should get the conservative address, and its
/// port must agree with the config default.
#[test]
fn default_listen_addr_is_loopback_on_the_config_default_port() {
    let cfg = SyncListenerConfig::default();
    assert_eq!(cfg.listen_addr.ip(), Ipv4Addr::LOCALHOST);
    assert_eq!(
        cfg.listen_addr.port(),
        crate::config::server::DEFAULT_SYNC_PORT
    );
}

#[test]
fn default_plaintext_sync_listener_is_loopback_only() {
    assert!(SyncListenerConfig::default().listen_addr.ip().is_loopback());
}

#[tokio::test]
async fn public_plaintext_sync_bind_is_rejected() {
    let config = SyncListenerConfig {
        listen_addr: "0.0.0.0:9090".parse().unwrap(),
        ..SyncListenerConfig::default()
    };
    let (bus, _) = ShutdownBus::new(Arc::new(ShutdownWatch::new()));
    let error = match start_sync_listener(config, None, bus).await {
        Ok(_) => panic!("public plaintext listener unexpectedly started"),
        Err(error) => error,
    };
    assert!(error.to_string().contains("TLS-terminating proxy"));
}

/// Boot binds `ServerConfig::sync_addr`, never `SyncListenerConfig`'s
/// default — so asserting that default is loopback proved nothing. Runs
/// the derivation and the guard together, which is what catches it.
#[tokio::test]
async fn config_derived_sync_addr_binds_under_a_routable_host() {
    let mut config = crate::config::server::ServerConfig::default();
    config.server.host = std::net::IpAddr::V4(Ipv4Addr::UNSPECIFIED);
    // Ephemeral: test the guard, not whether 9090 is free.
    config.server.ports.sync = 0;

    let addr = config.sync_addr();
    assert!(
        addr.ip().is_loopback(),
        "sync_addr must stay on loopback under a routable host: {addr}"
    );
    bind_sync_listener(addr)
        .await
        .expect("boot must derive an address this guard accepts");
}

/// An explicit routable sync bind is refused, not silently rewritten.
#[tokio::test]
async fn explicit_routable_sync_host_is_still_refused() {
    let mut config = crate::config::server::ServerConfig::default();
    config.server.sync_host = Some(std::net::IpAddr::V4(Ipv4Addr::UNSPECIFIED));
    config.server.ports.sync = 0;

    let error = bind_sync_listener(config.sync_addr())
        .await
        .expect_err("an explicit routable sync_host must be refused");
    assert!(error.to_string().contains("TLS-terminating proxy"));
}

#[tokio::test]
async fn shutdown_critical_barrier_stops_admitted_sync_tasks() {
    let listener = TcpListener::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        .await
        .expect("bind sync listener");
    let addr = listener.local_addr().expect("sync listener address");
    let (bus, _) = ShutdownBus::new(Arc::new(ShutdownWatch::new()));
    let state = serve_sync_listener(
        listener,
        SyncListenerConfig {
            listen_addr: addr,
            // The admitted task below never finishes, so the production
            // drain would be waited out in full.
            drain_timeout: Duration::from_millis(200),
            ..SyncListenerConfig::default()
        },
        None,
        bus.clone(),
    )
    .await;

    let _client = tokio::net::TcpStream::connect(addr)
        .await
        .expect("connect a stalled sync handshake");
    tokio::time::timeout(Duration::from_secs(1), async {
        while state.active_sessions.load(Ordering::Relaxed) != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("sync listener must own the admitted connection task");

    let mut shutdown = bus.handle();
    let sequencer = bus.initiate();
    shutdown.await_phase(ShutdownPhase::Closed).await;
    sequencer.await.expect("shutdown sequencer must complete");

    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 0);
}

fn listener_state() -> Arc<SyncListenerState> {
    // A short drain: the admitted task in these tests never finishes, so
    // the production default would be waited out in full.
    let config = SyncListenerConfig {
        drain_timeout: Duration::from_millis(200),
        ..SyncListenerConfig::default()
    };
    Arc::new(SyncListenerState::new(config))
}

fn test_shared_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create sync cleanup test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("sync-cleanup.wal"))
            .expect("open sync cleanup test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("construct sync cleanup SharedState");
    (shared, dir)
}

async fn wait_for_detached_cleanup(mut complete: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(2), async {
        while !complete() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached sync registration cleanup must complete promptly");
}

#[tokio::test]
async fn panicking_accepted_session_releases_accounting() {
    let state = listener_state();
    let guard = SyncSessionGuard::open(Arc::clone(&state))
        .expect("fresh listener state must allocate an accepted-session identity");
    let outcome = run_accepted_session(guard, async {
        panic!("sync panic payload must remain private");
    })
    .await;

    assert_eq!(outcome, ConnectionFutureOutcome::Panicked);
    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 0);
    assert_eq!(state.connections_accepted.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn aborted_accepted_session_releases_accounting() {
    let state = listener_state();
    let guard = SyncSessionGuard::open(Arc::clone(&state))
        .expect("fresh listener state must allocate an accepted-session identity");
    let task = tokio::spawn(run_accepted_session(guard, std::future::pending::<()>()));
    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 1);

    task.abort();
    let _ = task.await;

    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 0);
    assert_eq!(state.connections_accepted.load(Ordering::Relaxed), 1);
}

#[test]
fn accepted_sessions_from_the_same_peer_have_unique_ids() {
    let state = listener_state();
    let addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 41234));
    let first = SyncSessionGuard::open(Arc::clone(&state))
        .expect("first accepted session must allocate an identity");
    let second = SyncSessionGuard::open(Arc::clone(&state))
        .expect("second accepted session must allocate an identity");

    assert_ne!(first.session_id(addr), second.session_id(addr));
    assert_eq!(state.connections_accepted.load(Ordering::Relaxed), 2);
}

#[test]
fn accepted_session_identity_exhaustion_is_fail_closed() {
    let state = listener_state();
    state
        .connections_accepted
        .store(u64::MAX, Ordering::Relaxed);

    assert!(SyncSessionGuard::open(Arc::clone(&state)).is_none());
    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 0);
    assert_eq!(state.connections_accepted.load(Ordering::Relaxed), u64::MAX);
}

#[tokio::test]
async fn dropped_cleanup_guard_removes_every_session_registry() {
    let (shared, _dir) = test_shared_state();
    let session_id = "sync-cleanup-drop-regression".to_owned();

    let shape_baseline = shared.shape_registry.active_sessions();
    let crdt_baseline = shared.crdt_sync_delivery.session_count();
    let array_delivery_baseline = shared.array_delivery.active_sessions();
    let definition_baseline = shared.definition_sync_fanout.active_sessions();
    let presence_baseline = shared.presence.read().await.senders().len();

    shared.shape_registry.subscribe(
        &session_id,
        ShapeScope {
            tenant_id: 1,
            database_id: crate::types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "cleanup-shape".into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: "cleanup_collection".into(),
                predicate: Vec::new(),
            },
            description: "cleanup regression shape".into(),
            field_filter: Vec::new(),
        },
    );
    let (crdt_rx, crdt_control_rx) = shared.crdt_sync_delivery.register(
        session_id.clone(),
        7,
        1,
        crate::types::DatabaseId::DEFAULT,
        &DeliveryConfig::default(),
    );
    let array_delivery_rx = shared.array_delivery.register(session_id.clone());
    shared
        .array_subscriber_cursors
        .register(&session_id, "cleanup_array", None);
    let merger = shared.array_merger_registry.get_or_create(
        &session_id,
        crate::types::DatabaseId::DEFAULT,
        1,
        "cleanup_array",
    );
    let definition_rx = shared.definition_sync_fanout.register(
        session_id.clone(),
        1,
        crate::types::DatabaseId::DEFAULT,
    );
    let (presence_tx, _presence_rx) = mpsc::channel(1);
    shared
        .presence
        .write()
        .await
        .register_session(session_id.clone(), SessionSender::new(presence_tx));

    assert_eq!(shared.shape_registry.active_sessions(), shape_baseline + 1);
    assert_eq!(shared.crdt_sync_delivery.session_count(), crdt_baseline + 1);
    assert_eq!(
        shared.array_delivery.active_sessions(),
        array_delivery_baseline + 1
    );
    assert!(
        shared
            .array_subscriber_cursors
            .get(&session_id, "cleanup_array")
            .is_some()
    );
    assert_eq!(
        shared.definition_sync_fanout.active_sessions(),
        definition_baseline + 1
    );
    assert!(
        shared
            .presence
            .read()
            .await
            .senders()
            .contains_key(&session_id)
    );

    let (guard_created_tx, guard_created_rx) = oneshot::channel();
    let cleanup_shared = Arc::clone(&shared);
    let cleanup_session_id = session_id.clone();
    let guard_owner = tokio::spawn(async move {
        let _guard = SyncRegistrationCleanupGuard::new(Some(cleanup_shared), cleanup_session_id);
        let _ = guard_created_tx.send(());
        std::future::pending::<()>().await;
    });
    guard_created_rx
        .await
        .expect("cleanup guard owner must start before cancellation");
    guard_owner.abort();
    let _ = guard_owner.await;

    wait_for_detached_cleanup(|| {
        shared.shape_registry.active_sessions() == shape_baseline
            && shared.crdt_sync_delivery.session_count() == crdt_baseline
            && crdt_rx.is_closed()
            && crdt_control_rx.is_closed()
            && shared.array_delivery.active_sessions() == array_delivery_baseline
            && array_delivery_rx.is_closed()
            && shared
                .array_subscriber_cursors
                .get(&session_id, "cleanup_array")
                .is_none()
            && shared.definition_sync_fanout.active_sessions() == definition_baseline
            && definition_rx.is_closed()
    })
    .await;
    let replacement_merger = shared.array_merger_registry.get_or_create(
        &session_id,
        crate::types::DatabaseId::DEFAULT,
        1,
        "cleanup_array",
    );
    assert!(
        !Arc::ptr_eq(&merger, &replacement_merger),
        "cleanup must remove the prior session-scoped array merger"
    );
    shared.array_merger_registry.remove_session(&session_id);
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let presence = shared.presence.read().await;
            if presence.senders().len() == presence_baseline
                && !presence.senders().contains_key(&session_id)
            {
                break;
            }
            drop(presence);
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached cleanup must unregister presence promptly");
}

#[tokio::test]
async fn handshake_reset_unregisters_prior_session_bindings() {
    let (shared, _dir) = test_shared_state();
    let session_id = "sync-handshake-reset-regression".to_owned();

    shared.shape_registry.subscribe(
        &session_id,
        ShapeScope {
            tenant_id: 1,
            database_id: crate::types::DatabaseId::DEFAULT,
        },
        ShapeDefinition {
            shape_id: "reset-shape".into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: "reset_collection".into(),
                predicate: Vec::new(),
            },
            description: "handshake reset regression shape".into(),
            field_filter: Vec::new(),
        },
    );
    let (crdt_rx, crdt_control_rx) = shared.crdt_sync_delivery.register(
        session_id.clone(),
        7,
        1,
        crate::types::DatabaseId::DEFAULT,
        &DeliveryConfig::default(),
    );
    let array_delivery_rx = shared.array_delivery.register(session_id.clone());
    shared
        .array_subscriber_cursors
        .register(&session_id, "reset_array", None);
    let merger = shared.array_merger_registry.get_or_create(
        &session_id,
        crate::types::DatabaseId::DEFAULT,
        1,
        "reset_array",
    );
    let definition_rx = shared.definition_sync_fanout.register(
        session_id.clone(),
        1,
        crate::types::DatabaseId::DEFAULT,
    );
    let (presence_tx, _presence_rx) = mpsc::channel(1);
    shared
        .presence
        .write()
        .await
        .register_session(session_id.clone(), SessionSender::new(presence_tx));

    unregister_sync_session(&shared, &session_id).await;

    assert_eq!(shared.shape_registry.active_sessions(), 0);
    assert_eq!(shared.crdt_sync_delivery.session_count(), 0);
    assert!(crdt_rx.is_closed());
    assert!(crdt_control_rx.is_closed());
    assert_eq!(shared.array_delivery.active_sessions(), 0);
    assert!(array_delivery_rx.is_closed());
    assert!(
        shared
            .array_subscriber_cursors
            .get(&session_id, "reset_array")
            .is_none()
    );
    let replacement_merger = shared.array_merger_registry.get_or_create(
        &session_id,
        crate::types::DatabaseId::DEFAULT,
        1,
        "reset_array",
    );
    assert!(
        !Arc::ptr_eq(&merger, &replacement_merger),
        "handshake reset must remove the old array merger"
    );
    shared.array_merger_registry.remove_session(&session_id);
    assert_eq!(shared.definition_sync_fanout.active_sessions(), 0);
    assert!(definition_rx.is_closed());
    assert!(
        !shared
            .presence
            .read()
            .await
            .senders()
            .contains_key(&session_id)
    );
}

#[tokio::test]
async fn completed_accepted_session_releases_accounting() {
    let state = listener_state();
    let guard = SyncSessionGuard::open(Arc::clone(&state))
        .expect("fresh listener state must allocate an accepted-session identity");
    let outcome = run_accepted_session(guard, async {}).await;

    assert_eq!(outcome, ConnectionFutureOutcome::Completed(()));
    assert_eq!(state.active_sessions.load(Ordering::Relaxed), 0);
    assert_eq!(state.connections_accepted.load(Ordering::Relaxed), 1);
}
