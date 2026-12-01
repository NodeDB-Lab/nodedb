// SPDX-License-Identifier: BUSL-1.1

//! COMMIT / END / END TRANSACTION adapter.
//!
//! Thin pgwire shim over the protocol-neutral commit orchestrator in
//! `control/server/shared/session/commit.rs`: builds the pgwire Data-Plane
//! dispatch seam, drives `run_commit`, and shapes the neutral
//! [`CommitOutcome`] into a pgwire tag or error.

use std::future::Future;
use std::pin::Pin;

use pgwire::api::results::{Response, Tag};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::bridge::envelope::{ErrorCode, Response as DpResponse};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::{error_to_pg, error_to_sqlstate};
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;
use crate::control::server::shared::session::{
    AbortReason, CommitOutcome, SessionId, TxnDataPlane, commit, lifecycle,
};
use nodedb_physical::physical_task::PhysicalTask;

use super::super::core::NodeDbPgHandler;
use super::errors::calvin_cancelled_error;

/// pgwire Data-Plane dispatch seam for the neutral transaction orchestrator.
///
/// Wraps `dispatch_task_no_wal`.
pub(in crate::control::server::pgwire::handler) struct PgwireTxnDp<'a> {
    pub(in crate::control::server::pgwire::handler) handler: &'a NodeDbPgHandler,
}

impl TxnDataPlane for PgwireTxnDp<'_> {
    fn dispatch_no_wal<'a>(
        &'a self,
        task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<DpResponse>> + Send + 'a>> {
        Box::pin(self.handler.dispatch_task_no_wal(task))
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }

    fn shared_state(&self) -> Option<&crate::control::state::SharedState> {
        Some(&self.handler.state)
    }
}

impl NodeDbPgHandler {
    /// Handle COMMIT / END / END TRANSACTION.
    pub(in crate::control::server::pgwire::handler) async fn handle_commit(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<Vec<Response>> {
        match self.commit_session_outcome(identity, session_id).await? {
            CommitOutcome::Committed => Ok(vec![Response::Execution(Tag::new("COMMIT"))]),
            CommitOutcome::RolledBack => Ok(vec![Response::Execution(Tag::new("ROLLBACK"))]),
            CommitOutcome::Aborted { reason } => Err(commit_abort_to_pgerror(&reason)),
        }
    }

    /// Handle COMMIT / END ... AND CHAIN.
    pub(in crate::control::server::pgwire::handler) async fn handle_commit_chain(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<Vec<Response>> {
        let Some(access) = self.sessions.chain_access_mode(session_id) else {
            return Err(error_to_pg(&crate::Error::from(
                nodedb_types::NodeDbError::no_active_transaction("COMMIT AND CHAIN"),
            )));
        };
        match self.commit_session_outcome(identity, session_id).await? {
            CommitOutcome::Committed => {
                lifecycle::run_begin_with_access(&self.sessions, session_id, Some(access))
                    .map_err(|e| error_to_pg(&e))?;
                Ok(vec![Response::Execution(Tag::new("COMMIT"))])
            }
            CommitOutcome::RolledBack => {
                lifecycle::run_begin_with_access(&self.sessions, session_id, Some(access))
                    .map_err(|e| error_to_pg(&e))?;
                Ok(vec![Response::Execution(Tag::new("ROLLBACK"))])
            }
            CommitOutcome::Aborted { reason } => Err(commit_abort_to_pgerror(&reason)),
        }
    }

    /// Commit an implicit transaction opened for a multi-statement simple query,
    /// emitting no `COMMIT` tag on success.
    pub(in crate::control::server::pgwire::handler) async fn commit_implicit_block(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<()> {
        match self.commit_session_outcome(identity, session_id).await? {
            CommitOutcome::Committed | CommitOutcome::RolledBack => Ok(()),
            CommitOutcome::Aborted { reason } => Err(commit_abort_to_pgerror(&reason)),
        }
    }

    async fn commit_session_outcome(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> PgWireResult<CommitOutcome> {
        let dp = PgwireTxnDp { handler: self };
        let sync_database = crate::control::mirror::source::sync::commit_sync_database(
            &self.state,
            &self.sessions,
            session_id,
        );
        let outcome =
            commit::run_commit(&self.sessions, session_id, identity, &self.state, &dp).await;
        if matches!(outcome, CommitOutcome::Committed)
            && let Some(database) = sync_database
        {
            crate::control::mirror::source::sync::await_mirror_sync(&self.state, database)
                .await
                .map_err(|error| {
                    let (severity, code, message) = error_to_sqlstate(&error);
                    PgWireError::UserError(Box::new(ErrorInfo::new(
                        severity.to_owned(),
                        code.to_owned(),
                        message,
                    )))
                })?;
        }
        Ok(outcome)
    }
}

/// Map a neutral commit abort reason to the pgwire error the pre-extraction
/// COMMIT path emitted.
fn commit_abort_to_pgerror(reason: &AbortReason) -> PgWireError {
    let (severity, code, message): (&'static str, &'static str, String) = match reason {
        AbortReason::Serialization => (
            "ERROR",
            "40001",
            "could not serialize access due to concurrent update".to_owned(),
        ),
        AbortReason::BatchRejected { code } => {
            let code = code.clone().unwrap_or(ErrorCode::RejectedPrevalidation {
                reason: "transaction commit failed".to_owned(),
            });
            error_code_to_sqlstate(&code)
        }
        AbortReason::CalvinCancelled => return calvin_cancelled_error(),
        AbortReason::CalvinTimeout => (
            "ERROR",
            "57014",
            "timed out waiting for Calvin sequencer".to_owned(),
        ),
        AbortReason::SchemaChanged { detail } => (
            "ERROR",
            "40001",
            format!("could not serialize access due to concurrent schema change: {detail}"),
        ),
        AbortReason::Dispatch(e) | AbortReason::DdlPropose(e) => error_to_sqlstate(e),
    };
    PgWireError::UserError(Box::new(ErrorInfo::new(
        severity.to_owned(),
        code.to_owned(),
        message,
    )))
}
