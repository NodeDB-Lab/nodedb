// SPDX-License-Identifier: BUSL-1.1

//! Transaction control adapters for the native protocol: BEGIN, COMMIT,
//! ROLLBACK — thin shims over the protocol-neutral orchestrator in
//! `control/server/shared/session/`.
//!
//! Driving the neutral core means native GAINS everything pgwire already did:
//! Calvin multi-shard COMMIT, read-your-own-write SI exclusion, deferred offset
//! / GAP_FREE / DDL / notify flush on COMMIT, and DDL-buffer + GAP_FREE + cursor
//! + notify cleanup on ROLLBACK.

use std::future::Future;
use std::pin::Pin;

use nodedb_types::TraceId;
use nodedb_types::error::sqlstate;
use nodedb_types::protocol::NativeResponse;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;
use crate::control::server::shared::session::{
    AbortReason, CommitOutcome, TxnDataPlane, commit, lifecycle,
};
use crate::control::state::SharedState;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_sql::txn_control::TxnModes;

use super::super::super::dispatch_utils;
use super::DispatchCtx;

/// Native Data-Plane dispatch seam for the neutral transaction orchestrator.
///
/// Always dispatches through the direct SPSC write path using the task's
/// pre-classified `vshard_id`, mirroring pgwire's `dispatch_task_no_wal`.
/// The gateway must NOT be used here: commit-time tasks carry `MetaOp` plans
/// (`ResolveTxnPart`, `ApplyTransactionRedo`) with no named collection, so the
/// gateway's router cannot derive a route for them and falls back to
/// vShard 0 — durably applying the commit on the wrong core.
pub(crate) struct NativeTxnDp<'a> {
    pub(crate) state: &'a SharedState,
}

impl TxnDataPlane for NativeTxnDp<'_> {
    fn dispatch_no_wal<'a>(
        &'a self,
        task: PhysicalTask,
    ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
        let state = self.state;
        Box::pin(async move {
            dispatch_utils::dispatch_trusted_internal_write_to_data_plane(
                state,
                dispatch_utils::WriteDispatch {
                    tenant_id: task.tenant_id,
                    database_id: task.database_id,
                    vshard_id: task.vshard_id,
                    plan: task.plan,
                    trace_id: TraceId::ZERO,
                    event_source: crate::event::EventSource::User,
                    txn_id: task.txn_id,
                    wal_lsn: None,
                    // Batch COMMIT record, not per-task WAL append — see
                    // `dispatch_task_no_wal`'s equivalent limitation.
                    resolved_now_ms: None,
                    minted: None,
                    system_ordinal: None,
                },
            )
            .await
        })
    }

    fn event_source(&self) -> crate::event::EventSource {
        crate::event::EventSource::User
    }

    fn shared_state(&self) -> Option<&crate::control::state::SharedState> {
        Some(self.state)
    }
}

/// Handle `BEGIN` / `START TRANSACTION` and `OpCode::Begin`. A refused
/// `DEFERRABLE` fails with SQLSTATE 0A000 before the block opens, with the message pgwire sends. An access mode is stored the
/// way `SET TRANSACTION` stores it.
pub(crate) fn handle_begin(ctx: &DispatchCtx<'_>, seq: u64, modes: &TxnModes) -> NativeResponse {
    if let Some(message) = modes.refusal("BEGIN") {
        return sqlstate_error(seq, sqlstate::FEATURE_NOT_SUPPORTED, message);
    }
    // OpCode::Begin can arrive before any SQL statement has created the
    // session. `SessionStore::begin` no-ops when the peer has no entry, so
    // the session must exist first.
    ctx.sessions.ensure_session(*ctx.peer_addr);
    match lifecycle::run_begin_with_access(ctx.sessions, ctx.peer_addr.into(), modes.access) {
        Ok(()) => NativeResponse::status_row(seq, "BEGIN"),
        Err(e) => super::error_to_native(seq, &e),
    }
}

pub(crate) async fn handle_commit(ctx: &DispatchCtx<'_>, seq: u64) -> NativeResponse {
    let dp = NativeTxnDp { state: ctx.state };
    let sync_database = crate::control::mirror::source::sync::commit_sync_database(
        ctx.state,
        ctx.sessions,
        ctx.peer_addr,
    );
    match commit::run_commit(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.identity,
        ctx.state,
        &dp,
    )
    .await
    {
        CommitOutcome::Committed => {
            let response = NativeResponse::status_row(seq, "COMMIT");
            super::sql_planned::mirror_confirmed(ctx, seq, sync_database, response).await
        }
        CommitOutcome::RolledBack => NativeResponse::status_row(seq, "ROLLBACK"),
        CommitOutcome::Aborted { reason } => commit_abort_to_native(seq, &reason),
    }
}

pub(crate) async fn handle_commit_chain(ctx: &DispatchCtx<'_>, seq: u64) -> NativeResponse {
    let Some(access) = ctx.sessions.chain_access_mode(ctx.peer_addr) else {
        return super::error_to_native(
            seq,
            &crate::Error::from(nodedb_types::NodeDbError::no_active_transaction(
                "COMMIT AND CHAIN",
            )),
        );
    };
    let dp = NativeTxnDp { state: ctx.state };
    let sync_database = crate::control::mirror::source::sync::commit_sync_database(
        ctx.state,
        ctx.sessions,
        ctx.peer_addr,
    );
    match commit::run_commit(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.identity,
        ctx.state,
        &dp,
    )
    .await
    {
        CommitOutcome::Committed => {
            let response = match lifecycle::run_begin_with_access(
                ctx.sessions,
                ctx.peer_addr.into(),
                Some(access),
            ) {
                Ok(()) => NativeResponse::status_row(seq, "COMMIT"),
                Err(e) => super::error_to_native(seq, &e),
            };
            super::sql_planned::mirror_confirmed(ctx, seq, sync_database, response).await
        }
        CommitOutcome::RolledBack => {
            match lifecycle::run_begin_with_access(ctx.sessions, ctx.peer_addr.into(), Some(access))
            {
                Ok(()) => NativeResponse::status_row(seq, "ROLLBACK"),
                Err(e) => super::error_to_native(seq, &e),
            }
        }
        CommitOutcome::Aborted { reason } => commit_abort_to_native(seq, &reason),
    }
}

pub(crate) async fn handle_rollback(ctx: &DispatchCtx<'_>, seq: u64) -> NativeResponse {
    let dp = NativeTxnDp { state: ctx.state };
    // The session left the block either way. An error is reported: this
    // node can still hold part of the rolled-back state.
    match lifecycle::run_rollback(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.identity,
        ctx.state,
        &dp,
    )
    .await
    {
        Ok(()) => NativeResponse::status_row(seq, "ROLLBACK"),
        Err(e) => super::error_to_native(seq, &e),
    }
}

pub(crate) async fn handle_rollback_chain(ctx: &DispatchCtx<'_>, seq: u64) -> NativeResponse {
    let Some(access) = ctx.sessions.chain_access_mode(ctx.peer_addr) else {
        return super::error_to_native(
            seq,
            &crate::Error::from(nodedb_types::NodeDbError::no_active_transaction(
                "ROLLBACK AND CHAIN",
            )),
        );
    };
    let dp = NativeTxnDp { state: ctx.state };
    if let Err(e) = lifecycle::run_rollback(
        ctx.sessions,
        ctx.peer_addr.into(),
        ctx.identity,
        ctx.state,
        &dp,
    )
    .await
    {
        return super::error_to_native(seq, &e);
    }
    match lifecycle::run_begin_with_access(ctx.sessions, ctx.peer_addr.into(), Some(access)) {
        Ok(()) => NativeResponse::status_row(seq, "ROLLBACK"),
        Err(e) => super::error_to_native(seq, &e),
    }
}

/// Map a neutral commit abort reason to the native error frame. A batch
/// rejection carries the Data-Plane SQLSTATE. A dispatch or DDL-propose error
/// keeps the SQLSTATE and code of its typed error, as on pgwire.
pub(super) fn commit_abort_to_native(seq: u64, reason: &AbortReason) -> NativeResponse {
    // The numeric NodeDB code rides alongside the SQLSTATE wherever the abort
    // was classified: a UNIQUE violation that only surfaces at COMMIT is the
    // same condition as one caught at the statement, and must reach the client
    // as the same typed error rather than as an opaque `23505` string.
    let (code, message, ndb_code): (&'static str, String, u16) = match reason {
        AbortReason::Serialization => (
            "40001",
            "could not serialize access due to concurrent update".to_owned(),
            nodedb_types::error::ErrorCode::WRITE_CONFLICT.0,
        ),
        AbortReason::BatchRejected { code } => {
            let code = code.clone().unwrap_or(ErrorCode::RejectedPrevalidation {
                reason: "transaction commit failed".to_owned(),
            });
            let (_severity, sqlstate, message) = error_code_to_sqlstate(&code);
            let public = nodedb_types::NodeDbError::from(crate::Error::DataPlane(code));
            (
                sqlstate,
                format!("transaction commit failed: {message}"),
                public.code().0,
            )
        }
        AbortReason::CalvinCancelled => (
            "57014",
            "Calvin coordinator cancelled (deadline exceeded)".to_owned(),
            nodedb_types::error::ErrorCode::DEADLINE_EXCEEDED.0,
        ),
        AbortReason::CalvinTimeout => (
            "57014",
            "timed out waiting for Calvin sequencer".to_owned(),
            nodedb_types::error::ErrorCode::DEADLINE_EXCEEDED.0,
        ),
        AbortReason::SchemaChanged { detail } => (
            "40001",
            format!("could not serialize access due to concurrent schema change: {detail}"),
            nodedb_types::error::ErrorCode::WRITE_CONFLICT.0,
        ),
        AbortReason::Dispatch(e) => {
            let fields = super::native_error_fields(e);
            (
                fields.sqlstate,
                format!("transaction commit failed: {}", fields.message),
                fields.code.0,
            )
        }
        AbortReason::DdlPropose(e) => {
            let fields = super::native_error_fields(e);
            (fields.sqlstate, fields.message, fields.code.0)
        }
    };
    NativeResponse::error_with_code(seq, code, message, ndb_code)
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::ErrorCode as PublicCode;

    use super::*;

    fn frame(reason: &AbortReason) -> (String, String, u16) {
        let payload = commit_abort_to_native(1, reason)
            .error
            .expect("an aborted commit answers an error frame");
        (payload.code, payload.message, payload.ndb_code)
    }

    /// A buffered DDL refused at COMMIT keeps the class of its typed error,
    /// the same SQLSTATE pgwire renders for it.
    #[test]
    fn a_ddl_propose_abort_keeps_its_class() {
        let in_use = crate::Error::RoleInUse {
            role: "analyst".into(),
            dependents: crate::control::security::role_assignment::RoleDependents::Users(vec![
                "bob".into(),
            ]),
        };
        let (code, _, ndb_code) = frame(&AbortReason::DdlPropose(in_use));
        assert_eq!(code, "2BP01");
        assert_eq!(ndb_code, PublicCode::DEPENDENT_OBJECTS_EXIST.0);
    }

    /// A DDL step that failed at COMMIT answers the frame its own DDL
    /// error carries: the exact SQLSTATE, code and message.
    #[test]
    fn a_ddl_error_abort_keeps_its_sqlstate_and_code() {
        let ddl = crate::control::server::shared::ddl::DdlError::new(
            "42710",
            "index 'by_email' already exists",
        );
        let (code, message, ndb_code) = frame(&AbortReason::DdlPropose(crate::Error::from(ddl)));
        assert_eq!(code, "42710");
        assert_eq!(ndb_code, PublicCode::ALREADY_EXISTS.0);
        assert_eq!(message, "index 'by_email' already exists");
    }

    /// A commit dispatch error keeps its class instead of reading as a
    /// serialization failure.
    #[test]
    fn a_dispatch_abort_keeps_its_class() {
        let missing = crate::Error::CollectionNotFound {
            tenant_id: crate::types::TenantId::new(1),
            collection: "orders".into(),
        };
        let (code, message, ndb_code) = frame(&AbortReason::Dispatch(missing));
        assert_eq!(code, "42P01");
        assert_eq!(ndb_code, PublicCode::COLLECTION_NOT_FOUND.0);
        assert!(
            message.starts_with("transaction commit failed: "),
            "{message}"
        );
    }
}
