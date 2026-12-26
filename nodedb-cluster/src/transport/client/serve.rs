// SPDX-License-Identifier: BUSL-1.1

//! Inbound RPC accept loop.

use std::future::IntoFuture;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};
use tracing::{debug, info, warn};

use crate::error::Result;
use crate::transport::auth_context::AuthContext;
use crate::transport::peer_identity_store::PeerIdentityStore;
use crate::transport::rpc_handler::RaftRpcHandler;
use crate::transport::server;

use super::faults::TransportFaults;
use super::transport::NexarTransport;

const MAX_PENDING_HANDSHAKES: usize = 128;

/// How long one inbound handshake may hold a pending-handshake slot. A peer
/// that sends one QUIC Initial packet and goes quiet frees its slot after
/// this, not after Quinn's idle timeout.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The refusal `warn!` prints at most once per this many seconds.
const REFUSAL_WARN_INTERVAL_SECS: u64 = 10;

/// When the refusal warning last printed, in seconds since the epoch.
static LAST_REFUSAL_WARN: AtomicU64 = AtomicU64::new(0);

/// Whether a refusal warning is due: the first one, and then one per
/// interval. A stream of refusals under a handshake flood prints one line per
/// interval, not one per packet.
fn refusal_warning_due(last: &AtomicU64, now_secs: u64) -> bool {
    let previous = last.load(Ordering::Relaxed);
    now_secs.saturating_sub(previous) >= REFUSAL_WARN_INTERVAL_SECS
        && last
            .compare_exchange(previous, now_secs, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

async fn drive_incoming<H: RaftRpcHandler, S: PeerIdentityStore + ?Sized>(
    incoming: quinn::Incoming,
    permit: OwnedSemaphorePermit,
    handler: Arc<H>,
    auth: Arc<AuthContext>,
    identity_store: Arc<S>,
    faults: Arc<TransportFaults>,
    mut shutdown: watch::Receiver<bool>,
) {
    let peer = incoming.remote_address();
    if *shutdown.borrow() {
        return;
    }
    let mut handshake = pin!(incoming.into_future());
    let mut deadline = pin!(tokio::time::sleep(HANDSHAKE_TIMEOUT));
    let conn = loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
            }
            () = &mut deadline => {
                debug!(%peer, "raft handshake timed out");
                return;
            }
            res = &mut handshake => match res {
                Ok(conn) => break conn,
                Err(e) => {
                    debug!(%peer, error = %e, "raft handshake failed");
                    return;
                }
            }
        }
    };
    drop(permit);
    debug!(%peer, "accepted raft connection");
    if let Err(e) =
        server::handle_connection(conn, handler, auth, identity_store, faults, shutdown).await
    {
        debug!(%peer, error = %e, "raft connection ended");
    }
}

impl NexarTransport {
    /// Run the inbound RPC accept loop using the same identity store installed
    /// into the TLS verifiers at transport construction.
    pub async fn serve<H: RaftRpcHandler>(
        &self,
        handler: Arc<H>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        self.serve_with_identity(handler, Arc::clone(&self.identity_store), shutdown)
            .await
    }

    /// Run the inbound RPC accept loop with a caller-supplied identity store.
    ///
    /// For each incoming connection, spawns a task that accepts bidi streams
    /// and dispatches RPCs to the handler. The `shutdown` watch receiver is
    /// **cloned into every spawned child task** (per-connection and
    /// per-stream) so that a single `shutdown.send(true)` cancels every
    /// in-flight RPC at its next `.await` point and drops the handler Arc
    /// clones each task captured. Without this propagation, a shutdown of the
    /// top-level serve loop would leave grandchild tasks blocked forever on
    /// `quinn::Connection::accept_bi` / `quinn::RecvStream::read_exact`,
    /// pinning the handler Arc (and any redb file handles it holds) for the
    /// lifetime of the runtime.
    pub async fn serve_with_identity<H: RaftRpcHandler, S: PeerIdentityStore + ?Sized>(
        &self,
        handler: Arc<H>,
        identity_store: Arc<S>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        info!(node_id = self.node_id, addr = %self.local_addr(), "raft RPC server started");
        let handshake_slots = Arc::new(Semaphore::new(MAX_PENDING_HANDSHAKES));

        loop {
            tokio::select! {
                result = self.listener.accept() => {
                    match result {
                        Ok(incoming) => {
                            let Ok(permit) = Arc::clone(&handshake_slots).try_acquire_owned() else {
                                if refusal_warning_due(&LAST_REFUSAL_WARN, now_secs()) {
                                    warn!(
                                        peer = %incoming.remote_address(),
                                        "raft accept: pending handshake limit reached; refusing connection"
                                    );
                                }
                                incoming.refuse();
                                continue;
                            };
                            tokio::spawn(drive_incoming(
                                incoming,
                                permit,
                                handler.clone(),
                                self.auth().clone(),
                                identity_store.clone(),
                                self.faults.clone(),
                                shutdown.clone(),
                            ));
                        }
                        Err(e) => {
                            warn!(error = %e, "raft accept failed");
                        }
                    }
                }
                changed = shutdown.changed() => {
                    // A dropped sender also ends the loop.
                    if changed.is_err() || *shutdown.borrow() {
                        info!(node_id = self.node_id, "raft RPC server shutting down");
                        break;
                    }
                }
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_warning_prints_once_per_interval() {
        let last = AtomicU64::new(0);
        assert!(refusal_warning_due(&last, 1_000));
        assert!(!refusal_warning_due(&last, 1_000));
        assert!(!refusal_warning_due(
            &last,
            1_000 + REFUSAL_WARN_INTERVAL_SECS - 1
        ));
        assert!(refusal_warning_due(
            &last,
            1_000 + REFUSAL_WARN_INTERVAL_SECS
        ));
    }
}
