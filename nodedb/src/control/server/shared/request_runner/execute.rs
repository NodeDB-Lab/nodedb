// SPDX-License-Identifier: BUSL-1.1

//! Unified sequential multi-statement runner executing inside one implicit
//! transaction (`OpenSystemTxn` + `TxnSnapshotCut` + `ImplicitRetry` on `40001`).

use std::sync::Arc;

use crate::control::mirror::source::sync::{await_mirror_sync, commit_sync_database};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::ddl::DdlResult;
use crate::control::server::shared::session::conn_scope::scoped_system_txn;
use crate::control::server::shared::session::{SessionId, SessionStore};
use crate::control::server::shared::sql_split::Statement;
use crate::control::server::shared::statement_exec::StatementAnswer;
use crate::control::state::SharedState;
use crate::control::trigger::statement_txn::{
    ImplicitAttempt, ImplicitRetry, begin_implicit, finish_implicit,
};
use crate::types::{DatabaseId, TraceId};

use super::error::{RunnerCause, RunnerError};
use super::statement::execute_statements_in_attempt;
use super::unwrap::{IndexedStatement, WrapperEnd, unwrap_stateless_txn};

/// Structured output of one statement executed by [`run_multi_statement_txn`].
pub(crate) enum StatementOutput {
    Ddl(Vec<DdlResult>),
    Planned(StatementAnswer),
}

/// Complete output of a multi-statement request.
pub(crate) struct RequestOutput {
    pub(crate) statements: Vec<StatementOutput>,
    pub(crate) rolled_back: bool,
}

/// Inputs for the unified sequential multi-statement runner.
pub(crate) struct RunnerRequest<'a> {
    pub(crate) state: &'a Arc<SharedState>,
    pub(crate) identity: &'a AuthenticatedIdentity,
    pub(crate) scope: &'a RequestAuthScope<'a>,
    pub(crate) database_id: DatabaseId,
    pub(crate) trace_id: TraceId,
    pub(crate) sql: &'a str,
    pub(crate) statements: &'a [Statement],
    pub(crate) allow_wrapper: bool,
    /// Optional source session for stateful protocols (e.g. Native) so planning
    /// GUCs and prior `currval` state carry into the implicit transaction.
    pub(crate) session_overrides: Option<(&'a SessionStore, SessionId)>,
}

/// Entry point for stateless HTTP / NDJSON / WS multi-statement execution.
pub(crate) async fn run_stateless(req: RunnerRequest<'_>) -> Result<RequestOutput, RunnerError> {
    run_multi_statement_txn(req).await
}

/// Execute all statements in `req` sequentially inside one `OpenSystemTxn`,
/// observing read-your-own-writes and rolling back every write and buffered DDL
/// entry on any failure.
pub(crate) async fn run_multi_statement_txn(
    req: RunnerRequest<'_>,
) -> Result<RequestOutput, RunnerError> {
    let wrapper = unwrap_stateless_txn(req.sql, req.statements, req.allow_wrapper)?;
    let rollback_only = wrapper.wrapper_end == Some(WrapperEnd::Rollback);
    if wrapper.statements.is_empty() {
        return Ok(RequestOutput {
            statements: Vec::new(),
            rolled_back: rollback_only,
        });
    }

    let mut pacing = ImplicitRetry::new(req.state, !rollback_only);
    loop {
        let mut retry_safe = !rollback_only;
        let mut attempt_seq = None;
        let attempt = scoped_system_txn(run_attempt(
            &req,
            &wrapper.statements,
            wrapper.access_mode,
            wrapper.wrapper_end,
            &mut retry_safe,
            &mut attempt_seq,
        ))
        .await;

        match attempt {
            ImplicitAttempt::Committed((outputs, sync_database)) => {
                propagate_sequence_values(&req, attempt_seq.as_deref());
                if !rollback_only && let Some(database) = sync_database {
                    await_mirror_sync(req.state, database).await.map_err(|e| {
                        RunnerError::execution(None, req.sql, RunnerCause::Engine(e))
                    })?;
                }
                return Ok(RequestOutput {
                    statements: outputs.statements,
                    rolled_back: rollback_only,
                });
            }
            ImplicitAttempt::Failed(err) => {
                propagate_sequence_values(&req, attempt_seq.as_deref());
                return Err(err);
            }
            ImplicitAttempt::Conflict(conflict) => {
                if !retry_safe || !pacing.pause().await {
                    propagate_sequence_values(&req, attempt_seq.as_deref());
                    return Err(RunnerError::execution(
                        None,
                        req.sql,
                        RunnerCause::Engine(crate::Error::from(conflict)),
                    ));
                }
            }
        }
    }
}

/// Propagate non-transactional sequence draws (`nextval` / `setval`) from the
/// ephemeral implicit-transaction session back to the caller's session.
fn propagate_sequence_values(
    req: &RunnerRequest<'_>,
    attempt_seq: Option<&crate::control::sequence::SessionSequenceValues>,
) {
    if let (Some((src_sessions, src_id)), Some(drawn)) = (req.session_overrides, attempt_seq)
        && let Some(src_vals) = src_sessions.sequence_values(src_id)
    {
        src_vals.copy_from(drawn);
    }
}

async fn run_attempt(
    req: &RunnerRequest<'_>,
    statements: &[IndexedStatement<'_>],
    access_mode: Option<nodedb_sql::txn_control::AccessMode>,
    wrapper_end: Option<WrapperEnd>,
    retry_safe: &mut bool,
    attempt_seq: &mut Option<Arc<crate::control::sequence::SessionSequenceValues>>,
) -> ImplicitAttempt<(RequestOutput, Option<DatabaseId>), RunnerError> {
    let txn = match begin_implicit(req.state, req.identity) {
        Ok(txn) => txn,
        Err(error) => {
            return ImplicitAttempt::Failed(RunnerError::execution(
                None,
                req.sql,
                RunnerCause::Engine(error),
            ));
        }
    };

    let txn_ctx = match txn.txn_ctx() {
        Ok(ctx) => ctx,
        Err(error) => {
            txn.rollback().await;
            return ImplicitAttempt::Failed(RunnerError::execution(
                None,
                req.sql,
                RunnerCause::Engine(error),
            ));
        }
    };

    txn_ctx
        .sessions
        .set_current_database(txn_ctx.session_id, req.database_id);
    if let Some(access) = access_mode {
        txn_ctx
            .sessions
            .set_transaction_access_mode(txn_ctx.session_id, access);
    } else if let Some((src_sessions, src_id)) = req.session_overrides
        && src_sessions.is_read_only_transaction(src_id)
    {
        txn_ctx.sessions.set_transaction_access_mode(
            txn_ctx.session_id,
            nodedb_sql::txn_control::AccessMode::ReadOnly,
        );
    }

    // Seed prior `currval` state from the caller's session when provided,
    // and retain a handle to the attempt's `SessionSequenceValues` so any
    // non-transactional draws (`nextval` / `setval`) propagate back even if a
    // statement fails or rolls back.
    *attempt_seq = txn_ctx.sessions.sequence_values(txn_ctx.session_id);
    if let Some((src_sessions, src_id)) = req.session_overrides
        && let (Some(dst_vals), Some(src_vals)) =
            (attempt_seq.as_ref(), src_sessions.sequence_values(src_id))
    {
        dst_vals.copy_from(&src_vals);
    }

    let _read_scope = txn.enter_read_scope();
    let exec_result =
        execute_statements_in_attempt(req, &txn_ctx, statements, wrapper_end, retry_safe).await;

    let rollback_only = wrapper_end == Some(WrapperEnd::Rollback);
    if rollback_only {
        match exec_result {
            Ok((outputs, _sync_db, _seq_snapshot)) => {
                txn.rollback().await;
                return ImplicitAttempt::Committed((
                    RequestOutput {
                        statements: outputs,
                        rolled_back: true,
                    },
                    None,
                ));
            }
            Err(err) => {
                txn.rollback().await;
                return ImplicitAttempt::Failed(err);
            }
        }
    }

    let sync_database = match &exec_result {
        Ok((_, sync_write_seen, _)) => {
            commit_sync_database(req.state, txn_ctx.sessions, txn_ctx.session_id).or_else(|| {
                sync_write_seen
                    .then(|| {
                        req.state
                            .mirror
                            .pins
                            .holds_sync(req.database_id.as_u64())
                            .then_some(req.database_id)
                    })
                    .flatten()
            })
        }
        Err(_) => None,
    };

    let finish_input = exec_result.map(|(outputs, _, _)| {
        (
            RequestOutput {
                statements: outputs,
                rolled_back: false,
            },
            sync_database,
        )
    });

    finish_implicit(txn, finish_input, |err| {
        RunnerError::execution(None, req.sql, RunnerCause::Engine(err))
    })
    .await
}
