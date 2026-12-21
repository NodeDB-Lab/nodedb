// SPDX-License-Identifier: BUSL-1.1

//! Transaction context and detached session scope passed to staging gates.

use crate::control::state::SharedState;

use super::connection::SessionId;
use super::store::SessionStore;

/// Session store + collision-free session identity, bundled so the
/// protocol-neutral DDL dispatch path (`dispatch` -> `try_dispatch` ->
/// `upsert_document` / `insert_document` -> `plan_and_dispatch`, plus the
/// `COPY FROM` bulk-import chain) can thread one state identity down to
/// [`super::staging_gate::route_in_tx_write`] without coupling storage to
/// network provenance.
pub struct DmlTxnCtx<'a> {
    pub sessions: &'a SessionStore,
    pub session_id: SessionId,
}

impl DmlTxnCtx<'_> {
    /// Whether this session's reads must be linearizable.
    ///
    /// The session's `default_read_consistency` decides. A transport with no
    /// such setting (native, HTTP, RESP, ws, promql) never sets it, so its
    /// session reads the `ReadConsistency` default, `Strong`
    /// (`types/consistency.rs`, via `SessionStore::read_consistency`).
    pub fn linearizable_reads(&self) -> bool {
        self.sessions
            .read_consistency(self.session_id)
            .requires_leader()
    }

    /// The snapshot this context's next statement reads at: the block's
    /// snapshot inside an open block, taken at its first statement. A system
    /// transaction (a trigger or event action on its own private session)
    /// takes one as a client block does: its commit validates its reads at
    /// it. `None` outside a block.
    pub async fn txn_snapshot(
        &self,
        state: &SharedState,
    ) -> crate::Result<Option<super::TxnSnapshotCut>> {
        super::ensure_txn_snapshot(self.sessions, self.session_id, state).await
    }
}

/// An owned, session-less scope for callers with no BEGIN/COMMIT transaction
/// concept over their transport (stateless HTTP, autocommit test helpers).
///
/// It owns a fresh [`SessionStore`] and a private legacy session identity.
/// A fresh store reports [`super::state::TransactionState::Idle`] for that
/// identity, so [`super::staging_gate::route_in_tx_write`] answers `Read` for
/// a read and `Autocommit` for a write through a [`DmlTxnCtx`] borrowed from
/// here. Keep the scope alive for the duration of the dispatch call that
/// borrows its [`ctx`](Self::ctx).
pub struct DetachedTxnScope {
    sessions: SessionStore,
    session_id: SessionId,
}

impl Default for DetachedTxnScope {
    fn default() -> Self {
        Self::new()
    }
}

impl DetachedTxnScope {
    /// Create an owned session-less scope.
    pub fn new() -> Self {
        Self {
            sessions: SessionStore::new(),
            session_id: SessionId::from(std::net::SocketAddr::from(([0, 0, 0, 0], 0))),
        }
    }

    /// Borrow a [`DmlTxnCtx`] pointing at this scope's owned store + session identity.
    pub fn ctx(&self) -> DmlTxnCtx<'_> {
        DmlTxnCtx {
            sessions: &self.sessions,
            session_id: self.session_id,
        }
    }
}

#[cfg(test)]
#[path = "txn_ctx_tests.rs"]
mod tests;
