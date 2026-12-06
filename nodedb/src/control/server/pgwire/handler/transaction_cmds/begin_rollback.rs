// SPDX-License-Identifier: BUSL-1.1

//! BEGIN and ROLLBACK adapters — thin pgwire shims over the protocol-neutral
//! lifecycle orchestrator (`control/server/shared/session/lifecycle.rs`). The
//! staging-overlay release, DDL-buffer, and GAP_FREE rollback logic all live in
//! the neutral core. These functions check BEGIN's transaction modes and
//! shape the tag / error.

use pgwire::api::results::{Response, Tag};
use pgwire::error::PgWireResult;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::{SessionId, TransactionState, lifecycle};

use super::super::super::types::{error_to_pg, sqlstate_error};
use super::super::core::NodeDbPgHandler;
use super::commit::PgwireTxnDp;
use nodedb_sql::txn_control::TxnModes;

impl NodeDbPgHandler {
    /// Handle BEGIN / START TRANSACTION. A refused isolation level or
    /// `DEFERRABLE` fails with SQLSTATE 0A000 before the block opens. An
    /// access mode is stored the way `SET TRANSACTION` stores it.
    pub(in crate::control::server::pgwire::handler) fn handle_begin(
        &self,
        session_id: SessionId,
        modes: &TxnModes,
    ) -> PgWireResult<Vec<Response>> {
        if let Some(message) = modes.refusal("BEGIN") {
            return Err(sqlstate_error(
                nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED,
                &message,
            ));
        }
        match lifecycle::run_begin_with_access(&self.sessions, session_id, modes.access) {
            Ok(()) => Ok(vec![Response::Execution(Tag::new("BEGIN"))]),
            Err(e) => Err(error_to_pg(&e)),
        }
    }

    /// Handle ROLLBACK / ABORT.
    pub(in crate::control::server::pgwire::handler) async fn handle_rollback(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<Vec<Response>> {
        let dp = PgwireTxnDp { handler: self };
        // The session left the block either way. An error is reported: this
        // node can still hold part of the rolled-back state.
        lifecycle::run_rollback(&self.sessions, session_id, identity, &self.state, &dp)
            .await
            .map_err(|e| error_to_pg(&e))?;
        Ok(vec![Response::Execution(Tag::new("ROLLBACK"))])
    }

    /// Handle ROLLBACK / ABORT ... AND CHAIN.
    pub(in crate::control::server::pgwire::handler) async fn handle_rollback_chain(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<Vec<Response>> {
        let Some(access) = self.sessions.chain_access_mode(session_id) else {
            return Err(error_to_pg(&crate::Error::from(
                nodedb_types::NodeDbError::no_active_transaction("ROLLBACK AND CHAIN"),
            )));
        };
        let dp = PgwireTxnDp { handler: self };
        lifecycle::run_rollback(&self.sessions, session_id, identity, &self.state, &dp)
            .await
            .map_err(|e| error_to_pg(&e))?;
        lifecycle::run_begin_with_access(&self.sessions, session_id, Some(access))
            .map_err(|e| error_to_pg(&e))?;
        Ok(vec![Response::Execution(Tag::new("ROLLBACK"))])
    }

    /// Reclaim an abandoned transaction's Data-Plane staging overlays when a
    /// pgwire connection ends without COMMIT/ROLLBACK.
    ///
    /// A no-op when the connection had no open transaction (the common case).
    /// Otherwise drives the same neutral `run_rollback` path as an explicit
    /// ROLLBACK, using the identity stashed by `resolve_identity` on the last
    /// query — without it the overlays (keyed by `txn_id` per staged vShard)
    /// would leak for the process lifetime.
    pub(in crate::control::server::pgwire) async fn reclaim_open_txn(&self, session_id: SessionId) {
        if self.sessions.transaction_state(session_id) == TransactionState::Idle {
            return;
        }
        let Some(identity) = self.sessions.identity(session_id) else {
            return;
        };
        let dp = PgwireTxnDp { handler: self };
        // The connection is gone, so the log is the only place to report.
        if let Err(e) =
            lifecycle::run_rollback(&self.sessions, session_id, &identity, &self.state, &dp).await
        {
            tracing::error!(error = %e, "rollback of an abandoned pgwire transaction");
        }
    }
}
