// SPDX-License-Identifier: BUSL-1.1

//! Bridges `nodedb-cluster`'s per-node decommission signal into the
//! process-wide graceful shutdown path.
//!
//! `nodedb-cluster` has no process-shutdown primitive of its own —
//! `ShutdownWatch` lives in `nodedb`, and `nodedb-cluster` cannot depend on
//! this crate. When this node finishes decommissioning,
//! `RunningCluster::decommission_signal()` fires exactly once for this
//! node's own decommission (never for a peer's); this task drives that into
//! `ShutdownWatch::signal()` so the node exits through the same graceful
//! shutdown path SIGINT/SIGTERM already use.

use std::sync::Arc;

use tokio::sync::watch;

use crate::control::shutdown::{LoopRegistry, ShutdownPhase, ShutdownWatch, spawn_loop};

/// Spawn the task that drives `decommission_rx` into `shutdown`.
///
/// Registered in `registry` like any other background loop, so a normal
/// SIGINT/SIGTERM cancels this task via the same `ShutdownWatch` it would
/// otherwise signal. `ShutdownWatch::signal` is idempotent, so a race
/// between the decommission path and an operator-initiated shutdown is
/// harmless — whichever reaches `signal()` first wins, and the other is a
/// no-op.
pub fn spawn_decommission_shutdown_bridge(
    registry: &LoopRegistry,
    shutdown: &Arc<ShutdownWatch>,
    mut decommission_rx: watch::Receiver<bool>,
) {
    let signal_shutdown = Arc::clone(shutdown);
    // Joined at the Control Plane drain: the bridge owns no plane state and
    // resolves on the shutdown signal itself, so the first drain joins it.
    spawn_loop(
        registry,
        shutdown,
        "decommission_shutdown_bridge",
        ShutdownPhase::DrainingControlPlane,
        move |mut shutdown_rx| async move {
            tokio::select! {
                _ = shutdown_rx.wait_cancelled() => {}
                result = decommission_rx.changed() => {
                    if result.is_ok() && *decommission_rx.borrow() {
                        signal_shutdown.signal();
                    }
                }
            }
        },
    );
}

#[cfg(test)]
#[path = "decommission_bridge_tests.rs"]
mod tests;
