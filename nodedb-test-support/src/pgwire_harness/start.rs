// SPDX-License-Identifier: BUSL-1.1

//! Single-core `TestServer::start` on a one-node Raft cluster, plus
//! `take_dir` for handing the data directory to a subsequent restart.

use std::sync::Arc;
use std::time::Duration;

use nodedb::bridge::dispatch::Dispatcher;
use nodedb::config::auth::AuthMode;
use nodedb::control::server::pgwire::listener::PgListener;
use nodedb::control::state::SharedState;
use nodedb::event::{EventPlane, EventPlaneConfig, create_event_bus};
use nodedb::wal::WalManager;

use super::support::{bind_http_listener, bind_native_listener, init_test_memory_governor};
use super::types::{TestClient, TestDataDir, TestServer};

/// Knobs for spawning a `TestServer`. `Default` is the
/// `TestServer::start` config: trust-mode auth, lockout disabled.
pub(super) struct StartConfig {
    /// pgwire authentication mode.
    pub auth_mode: AuthMode,
    /// Whether to provision the normal `nodedb` harness superuser.
    /// Empty-store authentication coverage disables this so no credentials
    /// exist before its client connects.
    pub provision_superuser: bool,
    /// When `Some((max_failed, lockout_secs))`, configures the credential
    /// store's lockout policy before it is shared. `None` leaves lockout
    /// disabled (`max_failed_logins = 0`).
    pub lockout: Option<(u32, u64)>,
    /// Override for `QueryTuning::columnar_flush_threshold`.  `None` keeps the
    /// system default (65 536 rows).  Set to a small value (e.g. `4`) in tests
    /// that need to observe segment-flush behaviour without inserting 65k rows.
    pub columnar_flush_threshold: Option<usize>,
    /// Idle session timeout in seconds applied to the node's `SharedState`
    /// before it is shared. `0` (the default) leaves the idle watchdog
    /// disabled; a small value (e.g. `1`) lets tests exercise the pgwire
    /// listener's idle-timeout force-close and overlay reclamation.
    pub idle_timeout_secs: u64,
    /// Absolute session lifetime in seconds applied to `SharedState` before it
    /// is shared. `0` (the default) disables the absolute cap.
    pub session_absolute_timeout_secs: u64,
    /// When `Some`, installs the JWKS registry on `SharedState::jwks_registry`
    /// before the state is shared, so bearer-token routes (HTTP, native, and
    /// the sync WebSocket handshake) can authenticate JWTs. `None` leaves the
    /// node without any `[auth.jwt]` provider, which makes every presented
    /// bearer token unverifiable and therefore refused.
    pub jwks_registry: Option<Arc<nodedb::control::security::jwks::registry::JwksRegistry>>,
    /// When `Some`, replaces `SharedState::metering_config` before the state
    /// is shared. Metering is off by default, and both usage accounting and
    /// quota enforcement are no-ops while it is — so a test that exercises
    /// either has to turn it on here. Only the config is replaced: the
    /// catalog-backed `quota_manager` built by `new_with_credentials` is left
    /// in place, so quota definitions stay durable.
    pub metering: Option<nodedb::control::security::metering::config::MeteringConfig>,
    /// When `true`, installs `[backup_storage] local_root` at the data
    /// directory's `backups` subdirectory, so `file://` backup URIs resolve
    /// there. See [`TestServer::backup_root`].
    pub backup_root: bool,
    /// When `Some`, the graph tuning of the core and of `SharedState`. `None`
    /// keeps the defaults.
    pub graph_tuning: Option<nodedb_types::config::tuning::GraphTuning>,
    /// When `Some`, the PromQL tuning of `SharedState`. `None` keeps the
    /// defaults.
    pub promql_tuning: Option<nodedb_types::config::tuning::PromqlTuning>,
    /// When `Some`, how long a committed write waits for a sync mirror. `None`
    /// keeps the default.
    pub mirror_sync_timeout_ms: Option<u64>,
}

impl Default for StartConfig {
    fn default() -> Self {
        Self {
            auth_mode: AuthMode::Trust,
            provision_superuser: true,
            lockout: None,
            columnar_flush_threshold: None,
            idle_timeout_secs: 0,
            session_absolute_timeout_secs: 0,
            jwks_registry: None,
            metering: None,
            backup_root: false,
            graph_tuning: None,
            promql_tuning: None,
            mirror_sync_timeout_ms: None,
        }
    }
}

impl TestServer {
    /// Spawn a single-core NodeDB server and connect via pgwire (trust mode).
    pub async fn start() -> Self {
        Self::start_with_config(StartConfig::default()).await
    }

    /// Spawn a single-core NodeDB server in Trust mode without provisioning
    /// the normal harness superuser. This leaves the credential store empty
    /// for authentication lifecycle coverage.
    pub async fn start_empty_store_trust() -> Self {
        Self::start_with_config(StartConfig {
            provision_superuser: false,
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server with usage metering enabled, so
    /// quota accounting and enforcement actually run. All other settings stay
    /// at their defaults (trust-mode auth, lockout disabled).
    pub async fn start_with_metering(
        metering: nodedb::control::security::metering::config::MeteringConfig,
    ) -> Self {
        Self::start_with_config(StartConfig {
            metering: Some(metering),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server with a lowered
    /// `QueryTuning::columnar_flush_threshold` so tests can observe
    /// segment-flush behaviour on small datasets without inserting 65k rows.
    ///
    /// All other settings stay at their defaults (trust-mode auth, lockout
    /// disabled).  Mirrors `ClusterTestHarness::spawn_three_with_columnar_flush_threshold`.
    pub async fn start_with_columnar_flush_threshold(flush_threshold: usize) -> Self {
        Self::start_with_config(StartConfig {
            columnar_flush_threshold: Some(flush_threshold),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core server in pgwire **password mode** (SCRAM-SHA-256)
    /// with the credential lockout policy enabled (`5` failures → `300s`).
    ///
    /// The harness user `nodedb` keeps password `nodedb`; the returned
    /// client authenticates with it. Tests can then mutate the credential
    /// store and open further connections to exercise the SCRAM auth path.
    pub async fn start_password() -> Self {
        Self::start_with_config(StartConfig {
            auth_mode: AuthMode::Password,
            lockout: Some((5, 300)),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server with a short idle session timeout so
    /// tests can exercise the pgwire listener's idle-timeout watchdog: an
    /// idle-in-transaction connection is force-closed after `idle_secs`,
    /// triggering `on_connection_end` overlay reclamation. All other settings
    /// stay at their defaults (trust-mode auth, lockout disabled, no absolute
    /// cap).
    pub async fn start_with_idle_timeout(idle_secs: u64) -> Self {
        Self::start_with_config(StartConfig {
            idle_timeout_secs: idle_secs,
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server whose `SharedState` carries a JWKS
    /// registry, so bearer JWTs minted for one of its providers authenticate
    /// through the real `[auth.jwt]` verification pipeline. All other settings
    /// stay at their defaults (trust-mode auth, lockout disabled).
    pub async fn start_with_jwks(
        registry: Arc<nodedb::control::security::jwks::registry::JwksRegistry>,
    ) -> Self {
        Self::start_with_config(StartConfig {
            jwks_registry: Some(registry),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server whose core and Control Plane run with
    /// `graph_tuning`. All other settings stay at their defaults (trust-mode
    /// auth, lockout disabled).
    pub async fn start_with_graph_tuning(
        graph_tuning: nodedb_types::config::tuning::GraphTuning,
    ) -> Self {
        Self::start_with_config(StartConfig {
            graph_tuning: Some(graph_tuning),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server whose Control Plane runs with
    /// `promql_tuning`, so PromQL limit tests can set a small sample budget.
    /// All other settings stay at their defaults (trust-mode auth, lockout
    /// disabled).
    pub async fn start_with_promql_tuning(
        promql_tuning: nodedb_types::config::tuning::PromqlTuning,
    ) -> Self {
        Self::start_with_config(StartConfig {
            promql_tuning: Some(promql_tuning),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server whose committed write waits
    /// `sync_timeout_ms` for a sync mirror, so a test of each write path stays
    /// short. All other settings stay at their defaults.
    pub async fn start_with_mirror_sync_timeout(sync_timeout_ms: u64) -> Self {
        Self::start_with_config(StartConfig {
            mirror_sync_timeout_ms: Some(sync_timeout_ms),
            ..Default::default()
        })
        .await
    }

    /// Spawn a single-core NodeDB server and connect via pgwire.
    pub(super) async fn start_with_config(cfg: StartConfig) -> Self {
        let graph_tuning = cfg.graph_tuning.clone().unwrap_or_default();
        let dir = tempfile::tempdir().expect("create the temp data directory");
        let wal_path = dir.path().join("test.wal");
        let wal = Arc::new(WalManager::open_for_testing(&wal_path).expect("open the test WAL"));

        let (dispatcher, data_sides) = Dispatcher::new(1, 64);
        let (event_producers, event_consumers) = create_event_bus(1);

        // Use catalog-backed credential store (required for CREATE FUNCTION/TRIGGER/PROCEDURE).
        let catalog_path = dir.path().join("system.redb");
        let mut credential_store =
            nodedb::control::security::credential::store::CredentialStore::open(&catalog_path)
                .expect("open the credential store");
        // Apply the lockout policy before the store is shared — `set_lockout_policy`
        // needs `&mut`, so it cannot be called once wrapped in an `Arc`.
        if let Some((max_failed, lockout_secs)) = cfg.lockout {
            credential_store.set_lockout_policy(max_failed, lockout_secs, 0);
        }
        let credentials = Arc::new(credential_store);
        // Mirror production bootstrap so trust-mode listeners resolve a durable
        // configured principal rather than fabricating an ephemeral identity.
        if cfg.provision_superuser {
            match cfg.auth_mode {
                AuthMode::Trust => credentials
                    .bootstrap_trust_superuser("nodedb")
                    .expect("bootstrap trust superuser"),
                _ => credentials
                    .bootstrap_superuser("nodedb", "nodedb")
                    .expect("bootstrap password superuser"),
            }
        }
        // Ensure the built-in `default` database (id 0) is present in the
        // catalog so `USE DATABASE default` and `\c default` work in tests.
        // Idempotent: no-op if the descriptor is already there.
        let _ = credentials.catalog().bootstrap_default_database();
        let mut shared =
            SharedState::new_with_credentials(dispatcher, Arc::clone(&wal), credentials, false)
                .expect("build shared state");
        // The one-node cluster a server with no `[cluster]` section runs.
        let cluster = crate::single_node::init(dir.path())
            .await
            .expect("init the one-node cluster");
        {
            let s = Arc::get_mut(&mut shared).expect("shared state is not cloned yet");
            crate::single_node::wire(s, &cluster, dir.path()).expect("wire the one-node cluster");
            // Inject a fixed test KEK so backup tests produce encrypted envelopes.
            // Deterministic 32-byte key — same value every test run.
            s.backup_kek = Some(Arc::new([0x42u8; 32]));
            // A fixed credential key, so `CREATE CREDENTIAL` runs as on a configured server.
            s.remote_sources.credential_kek = Some(Arc::new(
                nodedb::control::security::source_credential::CredentialKek::from_bytes(
                    [0x43u8; 32],
                ),
            ));
            s.governor = init_test_memory_governor();
            s.tuning.graph = graph_tuning.clone();
            if let Some(promql_tuning) = cfg.promql_tuning {
                s.tuning.promql = promql_tuning;
            }
            if let Some(sync_timeout_ms) = cfg.mirror_sync_timeout_ms {
                s.tuning.mirror.sync_timeout_ms = sync_timeout_ms;
            }
            s.jwks_registry = cfg.jwks_registry;
            if let Some(metering) = cfg.metering {
                s.metering_config = metering;
            }
            if cfg.backup_root {
                let root = dir.path().join(super::backup::BACKUP_DIR);
                std::fs::create_dir_all(&root).expect("create backup root");
                let root = root.canonicalize().unwrap_or(root);
                s.backup_storage = Some(Arc::new(nodedb::config::server::BackupStorageSettings {
                    local_root: Some(root),
                    ..Default::default()
                }));
            }
            s.set_session_timeouts_for_test(
                cfg.idle_timeout_secs,
                cfg.session_absolute_timeout_secs,
            );
        }
        let shared = shared;
        // The same gateway install production boot runs, after every
        // `Arc::get_mut` above.
        nodedb::bootstrap::state_wiring::install_gateway(&shared).expect("install gateway");

        // Data Plane core. Share the SharedState's array_catalog so DDL
        // mutations made by the SQL converter are visible to the handler
        // (without this, CP and DP would each carry independent catalogs
        // and `OpenArray` post-DROP-and-recreate would see stale state).
        let mut core_stop_txs = Vec::new();
        let mut core_handles = Vec::new();
        for (idx, (data_side, event_producer)) in
            data_sides.into_iter().zip(event_producers).enumerate()
        {
            let (core_stop_tx, core_stop_rx) = std::sync::mpsc::channel::<()>();
            let core_handle =
                crate::core_loop_runner::spawn_core_loop(crate::core_loop_runner::CoreLoopSpawn {
                    idx,
                    node_id: shared.node_id,
                    // Single-core harness (`Dispatcher::new(1, ..)`).
                    num_cores: 1,
                    data_side,
                    core_dir: dir.path().to_path_buf(),
                    wal_source: wal.read_source(),
                    core_array_catalog: shared.array_catalog.clone(),
                    event_producer,
                    // Share the Control-Plane `SystemMetrics` so the Data-Plane
                    // core updates the same `active_txn_overlays` gauge tests read.
                    core_metrics: shared.system_metrics.clone(),
                    spill_quota: Some(Arc::clone(&shared.spill_quota)),
                    governor: shared.governor.clone(),
                    replay: None,
                    graph_tuning: graph_tuning.clone(),
                    query_tuning: {
                        let mut qt = nodedb_types::config::tuning::QueryTuning::default();
                        if let Some(threshold) = cfg.columnar_flush_threshold {
                            qt.columnar_flush_threshold = threshold;
                        }
                        qt
                    },
                    timeseries_tuning: nodedb_types::config::tuning::TimeseriesToning::default(),
                    // Seeded from the SAME durable catalog production reads, so a
                    // harness restart reconstructs cores the way a real one does.
                    // An empty catalog yields an empty seed, which is exactly what
                    // production gets booting a fresh data dir.
                    doc_config_seed: nodedb::bootstrap::data_plane::load_doc_config_registry_from(
                        shared.credentials.catalog(),
                    )
                    .expect("the catalog's collections read"),
                    dropped_doc_config_seed:
                        nodedb::bootstrap::data_plane::load_dropped_doc_config_registry_from(
                            shared.credentials.catalog(),
                        )
                        .expect("the catalog's dropped collections read"),
                    crs_set_seed: shared.credentials.catalog().custom_crs_set(),
                    event_interest: crate::core_loop_runner::event_interest_for(&shared),
                    stop_rx: core_stop_rx,
                });
            core_stop_txs.push(core_stop_tx);
            core_handles.push(core_handle);
        }

        // Response poller.
        let shared_poller = Arc::clone(&shared);
        let (poller_shutdown_tx, mut poller_shutdown_rx) = tokio::sync::watch::channel(false);
        let poller_handle = tokio::spawn(async move {
            let mut last_rate_reset = std::time::Instant::now();
            loop {
                shared_poller.poll_and_route_responses();
                super::support::reset_tenant_rate_counters_each_second(
                    &shared_poller,
                    &mut last_rate_reset,
                );
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(1)) => {}
                    _ = poller_shutdown_rx.changed() => break,
                }
            }
        });

        let watermark_store = Arc::new(
            nodedb::event::watermark::WatermarkStore::open(dir.path())
                .expect("open the watermark store"),
        );
        let trigger_dlq = Arc::new(std::sync::Mutex::new(
            nodedb::event::trigger::TriggerDlq::open(dir.path()).expect("open the trigger DLQ"),
        ));
        // Create the canonical bus before the Event Plane so every consumer
        // and listener observes the same shutdown phases.
        let (shutdown_bus, _) =
            nodedb::control::shutdown::ShutdownBus::new(Arc::clone(&shared.shutdown));
        let event_plane = EventPlane::spawn(EventPlaneConfig {
            consumers_rx: event_consumers,
            wal: Arc::clone(&wal),
            watermark_store,
            shared_state: Arc::clone(&shared),
            trigger_dlq,
            cdc_router: Arc::clone(&shared.cdc_router),
            shutdown: Arc::clone(&shared.shutdown),
            shutdown_bus: shutdown_bus.clone(),
        });

        // Raft, the lease loop, and the readiness production waits for
        // before it opens a listener.
        let raft = crate::single_node::start(&cluster, &shared, dir.path())
            .await
            .expect("start the one-node cluster");

        // PgWire listener.
        let pg_listener = PgListener::bind(
            "127.0.0.1:0"
                .parse()
                .expect("parse the loopback listener address"),
        )
        .await
        .expect("bind the pgwire listener");
        let pg_addr = pg_listener.local_addr();

        let conn_semaphore = Arc::new(tokio::sync::Semaphore::new(128));
        let shared_pg = Arc::clone(&shared);
        // Use the startup gate already on SharedState (a pre-fired placeholder
        // from `new_inner`). The listener starts accepting immediately.
        let test_startup_gate = Arc::clone(&shared.startup);
        let bus_pg = shutdown_bus.clone();
        let pg_sem = Arc::clone(&conn_semaphore);
        let listener_auth_mode = cfg.auth_mode.clone();
        let pg_handle = tokio::spawn(async move {
            pg_listener
                .run(
                    shared_pg,
                    listener_auth_mode,
                    None,
                    pg_sem,
                    test_startup_gate,
                    bus_pg,
                )
                .await
                .expect("run the pgwire listener");
        });

        // Native (MessagePack) listener — same SharedState, ephemeral port.
        let (native_port, native_handle) =
            bind_native_listener(&shared, &shutdown_bus, Arc::clone(&conn_semaphore)).await;
        let (http_port, http_handle) = bind_http_listener(&shared, &shutdown_bus).await;

        tokio::time::sleep(Duration::from_millis(50)).await;

        // Connect the normal harness client only when its superuser was
        // provisioned. Empty-store coverage opens its own selected identity.
        let (client, conn_handle) = if cfg.provision_superuser {
            let conn_str = match cfg.auth_mode {
                AuthMode::Password | AuthMode::Certificate => format!(
                    "host=127.0.0.1 port={} user=nodedb password=nodedb dbname=default",
                    pg_addr.port()
                ),
                AuthMode::Trust => format!(
                    "host=127.0.0.1 port={} user=nodedb dbname=default",
                    pg_addr.port()
                ),
            };
            let (client, connection) = tokio_postgres::connect(&conn_str, tokio_postgres::NoTls)
                .await
                .expect("pgwire connect failed");
            let conn_handle = tokio::spawn(async move {
                let _ = connection.await;
            });
            (TestClient::new(client), Some(conn_handle))
        } else {
            (TestClient::empty(), None)
        };

        Self {
            client,
            pg_port: pg_addr.port(),
            native_port,
            http_port,
            shared,
            conn_handle,
            shutdown_bus: Some(shutdown_bus),
            poller_shutdown_tx: Some(poller_shutdown_tx),
            core_stop_txs: Some(core_stop_txs),
            pg_handle: Some(pg_handle),
            native_handle: Some(native_handle),
            http_handle: Some(http_handle),
            poller_handle: Some(poller_handle),
            core_handles: Some(core_handles),
            event_plane: Some(event_plane),
            raft: Some(raft),
            _dir: dir,
        }
    }

    /// Consume the data directory from a live server so it outlives the
    /// server's lifetime. The server continues to run until dropped, but
    /// ownership of the temp dir moves to the caller so the files survive
    /// the `Drop` of `TestServer`.
    ///
    /// The returned `TestDataDir` must be kept alive until the caller is
    /// done with the on-disk state (i.e., after `open_on_path` returns).
    pub fn take_dir(mut self) -> (Self, TestDataDir) {
        // Replace the TempDir inside self with a new one (data plane has
        // already loaded everything, so the new "empty" dir is unused).
        // We do this by reconstructing with a sentinel. The original dir
        // is returned to the caller via TestDataDir.
        let original_dir = {
            // SAFETY: we swap the dir out before drop so neither the old
            // nor the new TempDir is double-freed.
            let placeholder = tempfile::tempdir().expect("create the placeholder temp directory");
            std::mem::replace(&mut self._dir, placeholder)
        };
        (self, TestDataDir(original_dir))
    }
}
