// SPDX-License-Identifier: BUSL-1.1

//! Inbound RPC accept loop.

use std::future::IntoFuture;
use std::pin::pin;
use std::sync::Arc;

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
    let conn = loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    return;
                }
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
                                warn!(
                                    peer = %incoming.remote_address(),
                                    "raft accept: pending handshake limit reached; refusing connection"
                                );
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
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        info!(node_id = self.node_id, "raft RPC server shutting down");
                        break;
                    }
                }
            }
        }

        Ok(())
    }
}
