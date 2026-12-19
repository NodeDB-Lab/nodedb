// SPDX-License-Identifier: BUSL-1.1

//! `NativeTestServer` — spawns a single-core NodeDB server with the native
//! (MessagePack/JSON) protocol listener bound to an ephemeral port.

use std::sync::Arc;
use std::time::Duration;

use nodedb::bridge::dispatch::Dispatcher;
use nodedb::config::auth::AuthMode;
use nodedb::control::server::listener::Listener;
use nodedb::control::state::SharedState;
use nodedb::data::executor::core_loop::CoreLoop;
use nodedb::event::{EventPlane, EventPlaneConfig, create_event_bus};
use nodedb::wal::WalManager;

/// The backup KEK every native test server wraps backups with.
pub const NATIVE_TEST_BACKUP_KEK: [u8; 32] = [0x24u8; 32];

/// A running native-protocol test server.
pub struct NativeTestServer {
    pub addr: std::net::SocketAddr,
    /// Shared Control-Plane state, exposed so tests can inspect the same
    /// metrics and authorization stores used by the running server.
    pub shared: Arc<SharedState>,
    pub(super) shutdown_bus: nodedb::control::shutdown::ShutdownBus,
    pub(super) poller_shutdown_tx: tokio::sync::watch::Sender<bool>,
    pub(super) core_stop_tx: std::sync::mpsc::Sender<()>,
    pub(super) _listener_handle: tokio::task::JoinHandle<()>,
    pub(super) _poller_handle: tokio::task::JoinHandle<()>,
    pub(super) _core_handle: tokio::task::JoinHandle<()>,
    pub(super) _event_plane: EventPlane,
    /// The one-node cluster's Raft side: its lease loop and subsystems.
    pub(super) raft: crate::single_node::OneNodeRaft,
    pub(super) _dir: tempfile::TempDir,
}

impl NativeTestServer {
    /// Spawn a single-core NodeDB server with the native listener bound to
    /// an ephemeral `127.0.0.1` port (trust-mode auth).
    pub async fn start() -> Self {
        Self::start_with_auth_mode_and_jwks(AuthMode::Trust, None).await
    }

    /// Spawn a single-core server that requires an explicit native Auth frame.
    pub async fn start_authenticated() -> Self {
        Self::start_with_auth_mode_and_jwks(AuthMode::Password, None).await
    }

    /// Spawn a single-core server that requires an explicit native Auth frame
    /// and installs `registry` on `SharedState::jwks_registry` before the
    /// native TCP listener starts.
    pub async fn start_with_jwks(
        registry: Arc<nodedb::control::security::jwks::registry::JwksRegistry>,
    ) -> Self {
        Self::start_with_auth_mode_and_jwks(AuthMode::Password, Some(registry)).await
    }

    async fn start_with_auth_mode_and_jwks(
        auth_mode: AuthMode,
        jwks_registry: Option<Arc<nodedb::control::security::jwks::registry::JwksRegistry>>,
    ) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal_path = dir.path().join("test.wal");
        let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("open wal"));

        let (dispatcher, data_sides) = Dispatcher::new(1, 64);
        let (event_producers, event_consumers) = create_event_bus(1);

        // Use catalog-backed credential store (mirrors pgwire_harness::start)
        // so the proposer's apply on this node and planner reads
        // (`OriginCatalog::get_collection`) resolve against a real catalog and
        // collections created over the native protocol are visible.
        let catalog_path = dir.path().join("system.redb");
        let credential_store =
            nodedb::control::security::credential::store::CredentialStore::open(&catalog_path)
                .expect("open credential store");
        let credentials = Arc::new(credential_store);
        // Mirror production bootstrap so trust-mode listeners resolve a durable
        // configured principal rather than fabricating an ephemeral identity.
        // The configured trust superuser is what `configured_trust_identity`
        // reads on the first native frame; `create_user` alone does not set it.
        match auth_mode {
            AuthMode::Trust => credentials
                .bootstrap_trust_superuser("nodedb")
                .expect("bootstrap trust superuser"),
            _ => credentials
                .bootstrap_superuser("nodedb", "nodedb")
                .expect("bootstrap password superuser"),
        }
        // Ensure the built-in `default` database (id 0) is present in the
        // catalog so the default connection database works in tests.
        let _ = credentials.catalog().bootstrap_default_database();
        let mut shared =
            SharedState::new_with_credentials(dispatcher, Arc::clone(&wal), credentials, false)
                .expect("build shared state");
        // What production boot wires from `[backup_encryption]` and
        // `[backup_storage]`: `file://` backup URIs resolve inside the
        // server's `backups` directory.
        let backup_root = dir.path().join("backups");
        std::fs::create_dir_all(&backup_root).expect("create backup root");
        let cluster = crate::single_node::init(dir.path())
            .await
            .expect("init the one-node cluster");
        {
            let state = Arc::get_mut(&mut shared).expect("state is not shared yet");
            crate::single_node::wire(state, &cluster, dir.path())
                .expect("wire the one-node cluster");
            state.backup_kek = Some(Arc::new(NATIVE_TEST_BACKUP_KEK));
            state.backup_storage = Some(Arc::new(nodedb::config::server::BackupStorageSettings {
                local_root: Some(backup_root),
                ..Default::default()
            }));
            state.jwks_registry = jwks_registry;
        }
        // The same gateway install production boot runs.
        nodedb::bootstrap::state_wiring::install_gateway(&shared).expect("install gateway");

        let data_side = data_sides.into_iter().next().expect("data side");
        let core_dir = dir.path().to_path_buf();
        let wal_source = wal.read_source();
        let event_producer = event_producers.into_iter().next().expect("event producer");
        let core_array_catalog = shared.array_catalog.clone();
        // Share the Control-Plane `SystemMetrics` so the Data-Plane core updates
        // the same `active_txn_overlays` gauge tests read via `shared`.
        let core_metrics = shared.system_metrics.clone();
        let (core_stop_tx, core_stop_rx) = std::sync::mpsc::channel::<()>();
        let _core_handle = tokio::task::spawn_blocking(move || {
            let mut core = CoreLoop::open_with_array_catalog(
                nodedb::data::executor::core_loop::CoreOpenParams {
                    core_id: 0,
                    request_rx: data_side.request_rx,
                    response_tx: data_side.response_tx,
                    data_dir: &core_dir,
                    wal_source,
                    hlc: std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
                    governor: nodedb::data::executor::core_loop::test_governor(),
                },
                core_array_catalog,
            )
            .expect("open core");
            core.set_event_producer(event_producer);
            core.set_num_cores(1);
            if let Some(m) = core_metrics {
                core.set_metrics(m);
            }
            while matches!(
                core_stop_rx.try_recv(),
                Err(std::sync::mpsc::TryRecvError::Empty)
            ) {
                core.tick();
                std::thread::sleep(Duration::from_millis(1));
            }
        });

        let shared_poller = Arc::clone(&shared);
        let (poller_shutdown_tx, mut poller_shutdown_rx) = tokio::sync::watch::channel(false);
        let _poller_handle = tokio::spawn(async move {
            loop {
                shared_poller.poll_and_route_responses();
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                    _ = poller_shutdown_rx.changed() => break,
                }
            }
        });

        let watermark_store = Arc::new(
            nodedb::event::watermark::WatermarkStore::open(dir.path()).expect("watermark"),
        );
        let trigger_dlq = Arc::new(std::sync::Mutex::new(
            nodedb::event::trigger::TriggerDlq::open(dir.path()).expect("trigger dlq"),
        ));
        let (shutdown_bus, _) =
            nodedb::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
        let _event_plane = EventPlane::spawn(EventPlaneConfig {
            consumers_rx: event_consumers,
            wal: Arc::clone(&wal),
            watermark_store,
            shared_state: Arc::clone(&shared),
            trigger_dlq,
            cdc_router: Arc::clone(&shared.cdc_router),
            shutdown: Arc::clone(&shared.shutdown),
            shutdown_bus: shutdown_bus.clone(),
        });

        let raft = crate::single_node::start(&cluster, &shared, dir.path())
            .await
            .expect("start the one-node cluster");

        let listener = Listener::bind("127.0.0.1:0".parse().expect("addr"))
            .await
            .expect("bind");
        let addr = listener.local_addr();

        let shared_listener = Arc::clone(&shared);
        let test_startup_gate = Arc::clone(&shared.startup);
        let bus_listener = shutdown_bus.clone();
        // The registry `SharedState` carries, not a fresh one: quota DDL
        // installs its caps there. A private registry leaves the listener
        // enforcing no caps at all.
        let listener_admission = Arc::clone(&shared.admission_registry);
        let _listener_handle = tokio::spawn(async move {
            listener
                .run(nodedb::control::server::listener::ListenerRunParams {
                    state: shared_listener,
                    auth_mode,
                    tls_acceptor: None,
                    conn_semaphore: Arc::new(tokio::sync::Semaphore::new(128)),
                    startup_gate: test_startup_gate,
                    bus: bus_listener,
                    admission: listener_admission,
                })
                .await
                .expect("listener");
        });

        tokio::time::sleep(Duration::from_millis(50)).await;

        Self {
            addr,
            shared: Arc::clone(&shared),
            shutdown_bus,
            poller_shutdown_tx,
            core_stop_tx,
            _listener_handle,
            _poller_handle,
            _core_handle,
            _event_plane,
            raft,
            _dir: dir,
        }
    }

    /// A `file://` URI of `name` inside this server's backup root.
    pub fn backup_uri(&self, name: &str) -> String {
        format!(
            "file://{}/{name}",
            self._dir.path().join("backups").display()
        )
    }

    /// Shut down the server and give background tasks time to unwind.
    pub async fn shutdown(mut self) {
        self.shutdown_bus.initiate();
        let _ = self.poller_shutdown_tx.send(true);
        let _ = self.core_stop_tx.send(());
        self.raft.shutdown(&self.shared).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
