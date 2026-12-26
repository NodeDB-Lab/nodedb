// SPDX-License-Identifier: BUSL-1.1

//! Connection admission setup, listener binding, the startup banner,
//! signal-handler spawn, and shared TLS acceptor construction.

use std::sync::Arc;
use std::time::Duration;

use nodedb::ServerConfig;
use nodedb::bootstrap;
use nodedb::control::cluster::ClusterHandle;
use nodedb::control::server::tls_reload::{TlsAcceptorWatch, start_tls_reloader};
use nodedb::control::shutdown::ShutdownBus;
use nodedb::control::state::SharedState;

/// Every value the tail of `main()` needs after connection admission +
/// listener setup, bundled so the call site doesn't juggle nine
/// separate `let`s.
pub(crate) struct ListenerSetup {
    pub(crate) conn_semaphore: Arc<tokio::sync::Semaphore>,
    pub(crate) admission_registry: Arc<nodedb::control::server::admission::AdmissionRegistry>,
    /// Every protocol socket. HTTP listens at once. The client protocols
    /// listen only once the node is ready.
    pub(crate) bound: bootstrap::listeners::BoundListeners,
    pub(crate) tls_watch: Option<TlsAcceptorWatch>,
    pub(crate) _tls_tx:
        Option<tokio::sync::watch::Sender<Option<Arc<tokio_rustls::rustls::ServerConfig>>>>,
    pub(crate) native_tls_enabled: bool,
}

/// Create the connection semaphore + admission registry, bind all
/// listeners, print the startup banner, spawn signal handlers, and
/// build the shared TLS acceptor. Runs between background-loop spawn
/// and cluster-ready wait, kept out of `main()` for readability.
pub(crate) async fn setup(
    shared: &Arc<SharedState>,
    config: &ServerConfig,
    cluster_mode_str: &str,
    shutdown_bus: &ShutdownBus,
    cluster_handle: Arc<ClusterHandle>,
) -> anyhow::Result<ListenerSetup> {
    // Create shared connection semaphore — enforced across all listeners.
    let conn_semaphore = Arc::new(tokio::sync::Semaphore::new(config.server.max_connections));

    // Reuse the admission registry owned by SharedState so every transport
    // observes the same runtime database and tenant connection quotas.
    let admission_registry = Arc::clone(&shared.admission_registry);
    tracing::info!(
        max_connections = config.server.max_connections,
        "connection limit configured"
    );

    // Bind all listeners — every protocol, including HTTP and sync — before
    // starting any accept loop, so a port conflict fails boot here rather
    // than after the node is already serving other protocols. Only HTTP
    // listens now. The client protocols listen once the node is ready.
    let bound = bootstrap::listeners::bind_listeners(config)?;

    // Startup banner (and trust-mode warning if applicable).
    bootstrap::credentials::print_startup_banner(config, cluster_mode_str);

    // Spawn graceful shutdown and force-stop signal handlers.
    bootstrap::signal::spawn_signal_handlers(
        Arc::clone(shared),
        Arc::clone(&conn_semaphore),
        config.server.max_connections,
        shutdown_bus.clone(),
        cluster_handle,
    );

    // Build shared TLS watch if configured. Per-protocol flags control which
    // listeners attach it; each listener reads the current `Arc<ServerConfig>`
    // from the watch channel on every accepted connection.
    let (tls_watch, _tls_tx) = match &config.server.tls {
        Some(tls) => {
            let check_interval = Duration::from_secs(tls.cert_reload_interval_secs.unwrap_or(3600));
            let (tls_rx, tls_tx) = start_tls_reloader(tls, check_interval, Arc::clone(shared))?;
            tracing::info!(
                reload_interval_secs = check_interval.as_secs(),
                "TLS enabled with hot rotation"
            );
            (Some(tls_rx), Some(tls_tx))
        }
        None => (None, None),
    };

    let tls_flags = config.server.tls.as_ref();
    let native_tls_enabled = tls_flags.is_some_and(|t| t.native);

    Ok(ListenerSetup {
        conn_semaphore,
        admission_registry,
        bound,
        tls_watch,
        _tls_tx,
        native_tls_enabled,
    })
}
