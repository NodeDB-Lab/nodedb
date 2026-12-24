// SPDX-License-Identifier: BUSL-1.1

//! Per-statement execution inside one attempt's [`super::execute::run_multi_statement_txn`]
//! transaction, routing DDL/Graph/Fusion through `ddl::dispatch` and SQL
//! through `plan_authorize_and_admit_in_txn` + `statement_exec::run_statement_loop`.

use std::sync::Arc;

use nodedb_physical::physical_plan::{CrdtOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::planner::calvin::edge_truncate::is_truncate;
use crate::control::planner::context::QueryContext;
use crate::control::sequence::{SessionSequenceAccess, SessionSequenceValues};
use crate::control::server::session_auth::apply_per_query_on_deny;
use crate::control::server::shared::ddl::{self, DdlResult};
use crate::control::server::shared::plan_admission::{
    PlanAdmissionRequest, plan_authorize_and_admit_in_txn,
};
use crate::control::server::shared::planning_overrides::apply_planning_session_overrides;
use crate::control::server::shared::returning::StagedReturningBudget;
use crate::control::server::shared::session::audit_context::AuditScope;
use crate::control::server::shared::session::staging_gate::non_transactional_write;
use crate::control::server::shared::session::{DmlTxnCtx, ensure_txn_snapshot};
use crate::control::server::shared::statement_exec::{
    PlannedStatement, StatementAnswer, StatementAt, StatementError, StatementExec,
    run_statement_loop,
};
use crate::control::server::shared::txn_route::statement_fires_joined_body;
use crate::control::server::shared::write_admission::{all_writes_bufferable, plan_is_write};

use super::classify::is_simple_dml_write_without_read;
use super::error::{RunnerCause, RunnerError};
use super::execute::{RunnerRequest, StatementOutput};
use super::unwrap::{IndexedStatement, WrapperEnd};

pub(super) type AttemptSuccess = (
    Vec<StatementOutput>,
    bool,
    Option<Arc<SessionSequenceValues>>,
);

pub(super) async fn execute_statements_in_attempt(
    req: &RunnerRequest<'_>,
    txn_ctx: &DmlTxnCtx<'_>,
    statements: &[IndexedStatement<'_>],
    wrapper_end: Option<WrapperEnd>,
    retry_safe: &mut bool,
) -> Result<AttemptSuccess, RunnerError> {
    let state = req.state;
    let total = req.statements.len();
    let tenant_id = req.identity.tenant_id;
    let query_ctx = QueryContext::for_state_with_lease(state);
    configure_query_ctx(&query_ctx, req, txn_ctx);

    let mut outputs = Vec::with_capacity(statements.len());
    let mut sync_write_seen = false;
    let mut edge_truncate_enabled = false;
    let mut returning_budget = StagedReturningBudget::new(&state.tuning.network);

    for (pos, indexed) in statements.iter().enumerate() {
        let trimmed = indexed.statement.text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let at = StatementAt::of(indexed.index, total);
        txn_ctx
            .sessions
            .end_statement_check_values(txn_ctx.session_id);
        let _audit = AuditScope::statement(req.identity, trimmed);
        let (clean_sql, stmt_scope) = apply_per_query_on_deny(trimmed, req.scope.clone());

        if let Some(result) =
            ddl::dispatch(state, req.identity, clean_sql, req.database_id, txn_ctx).await
        {
            match result {
                Ok(results) => {
                    if results_wrote(&results) {
                        sync_write_seen = true;
                    }
                    outputs.push(StatementOutput::Ddl(results));
                    continue;
                }
                Err(ddl_err) => {
                    return Err(RunnerError::admission(
                        at,
                        req.sql,
                        RunnerCause::Ddl(ddl_err),
                    ));
                }
            }
        }

        state
            .check_tenant_quota(tenant_id)
            .map_err(|err| RunnerError::admission(at, req.sql, RunnerCause::Engine(err)))?;

        let snapshot = ensure_txn_snapshot(txn_ctx.sessions, txn_ctx.session_id, state)
            .await
            .map_err(|err| RunnerError::admission(at, req.sql, RunnerCause::Engine(err)))?;
        query_ctx.set_txn_snapshot(snapshot);
        let read_txn = txn_ctx.sessions.tx_id(txn_ctx.session_id);
        query_ctx.set_txn_id(read_txn);
        query_ctx.set_session_sequences(txn_ctx.sessions.sequence_values(txn_ctx.session_id));

        let admission = plan_authorize_and_admit_in_txn(
            PlanAdmissionRequest {
                state,
                query_ctx: &query_ctx,
                scope: &stmt_scope,
                sql: clean_sql,
                trace_id: req.trace_id,
            },
            read_txn,
        )
        .await
        .map_err(|err| RunnerError::admission(at, req.sql, RunnerCause::Engine(err)))?;

        if admission.tasks.is_empty() {
            outputs.push(StatementOutput::Planned(StatementAnswer::empty()));
            continue;
        }

        let _request = state.tenant_request_guard(tenant_id);

        admission
            .lease_scope
            .check_not_revoked()
            .map_err(|err| RunnerError::admission(at, req.sql, RunnerCause::Engine(err)))?;

        if let Some(refusal) = check_transaction_bufferability(&admission.tasks) {
            return Err(RunnerError::admission(
                at,
                req.sql,
                RunnerCause::Engine(refusal),
            ));
        }

        let fires_joined = statement_fires_joined_body(state, &admission.tasks);
        if fires_joined {
            *retry_safe = false;
        }

        if wrapper_end.is_none()
            && !edge_truncate_enabled
            && should_allow_tx_edge_truncate(&admission.tasks, &statements[pos + 1..], fires_joined)
        {
            txn_ctx.sessions.allow_tx_edge_truncate(txn_ctx.session_id);
            edge_truncate_enabled = true;
        }

        let sequences = SessionSequenceAccess::for_session(
            state,
            txn_ctx.sessions.sequence_values(txn_ctx.session_id),
            req.database_id,
            tenant_id,
        )
        .with_read_only(
            txn_ctx
                .sessions
                .is_read_only_transaction(txn_ctx.session_id),
        );
        let exec = StatementExec {
            state,
            identity: req.identity,
            scope: &stmt_scope,
            output_schema: Some(&admission.output_schema),
            database_id: req.database_id,
            sequences: &sequences,
        };
        let read_only = admission.tasks.iter().all(|t| !plan_is_write(&t.plan));
        if !read_only {
            sync_write_seen = true;
        }
        let lease_scope = Arc::new(admission.lease_scope);
        let guard_scope = read_only.then(|| Arc::clone(&lease_scope));
        let planned = PlannedStatement {
            tasks: admission.tasks,
            plan_lease_scope: lease_scope,
            sum_target_reads: admission.sum_target_reads,
        };

        let loop_fut = run_statement_loop(
            &exec,
            planned,
            Some(txn_ctx),
            false,
            Some(&mut returning_budget),
        );
        let answer_res = match guard_scope {
            Some(lease) => match lease.guard(loop_fut).await {
                Ok(inner) => inner,
                Err(revoked) => Err(StatementError::Error(revoked)),
            },
            None => loop_fut.await,
        };

        match answer_res {
            Ok(answer) => outputs.push(StatementOutput::Planned(answer)),
            Err(stmt_err) => {
                return Err(classify_statement_failure(at, req.sql, stmt_err));
            }
        }
    }

    let seq_snapshot = txn_ctx.sessions.sequence_values(txn_ctx.session_id);
    Ok((outputs, sync_write_seen, seq_snapshot))
}

fn configure_query_ctx(query_ctx: &QueryContext, req: &RunnerRequest<'_>, txn_ctx: &DmlTxnCtx<'_>) {
    if let Some((src_sessions, src_id)) = req.session_overrides {
        apply_planning_session_overrides(
            query_ctx,
            src_sessions,
            req.state,
            src_id,
            req.identity.tenant_id,
        );
    } else {
        let max_dim = req
            .state
            .tenants
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .quota(req.identity.tenant_id)
            .max_vector_dim;
        query_ctx.set_max_vector_dim(max_dim);
        query_ctx.set_read_only_transaction(
            txn_ctx
                .sessions
                .is_read_only_transaction(txn_ctx.session_id),
        );
        let client_encoding = txn_ctx
            .sessions
            .get_parameter(txn_ctx.session_id, "client_encoding")
            .unwrap_or_else(|| "UTF8".to_owned());
        query_ctx.set_client_encoding(&client_encoding);
    }
    query_ctx.set_session_sequences(txn_ctx.sessions.sequence_values(txn_ctx.session_id));
}

fn check_transaction_bufferability(tasks: &[PhysicalTask]) -> Option<crate::Error> {
    if tasks.iter().any(|t| {
        matches!(
            &t.plan,
            PhysicalPlan::Crdt(CrdtOp::Apply { .. } | CrdtOp::ApplyAuthenticated { .. })
        )
    }) {
        return Some(crate::Error::CrdtApplyForbiddenInTransaction);
    }
    if !all_writes_bufferable(tasks) {
        let failing = tasks
            .iter()
            .find(|t| {
                crate::control::planner::calvin::is_write_plan(&t.plan)
                    && !crate::control::server::shared::write_admission::plan_requires_txn_buffering(
                        &t.plan,
                    )
            })
            .map(|t| non_transactional_write(&t.plan))
            .unwrap_or_else(|| "a non-transactional write".to_owned());
        return Some(crate::Error::NotInTransactionBlock { statement: failing });
    }
    None
}

fn should_allow_tx_edge_truncate(
    tasks: &[PhysicalTask],
    remaining: &[IndexedStatement<'_>],
    fires_joined: bool,
) -> bool {
    if fires_joined {
        return false;
    }
    if !tasks.iter().any(|t| is_truncate(&t.plan)) {
        return false;
    }
    let current_tail_is_write_only = tasks
        .iter()
        .skip_while(|t| !is_truncate(&t.plan))
        .all(|t| plan_is_write(&t.plan));
    if !current_tail_is_write_only {
        return false;
    }
    remaining
        .iter()
        .all(|s| is_simple_dml_write_without_read(&s.statement.text))
}

fn results_wrote(results: &[DdlResult]) -> bool {
    results.iter().any(|r| {
        matches!(
            r,
            DdlResult::Returning { .. }
                | DdlResult::Status {
                    rows_affected: Some(_),
                    ..
                }
        )
    })
}

fn classify_statement_failure(
    at: Option<StatementAt>,
    full_sql: &str,
    stmt_err: StatementError,
) -> RunnerError {
    match &stmt_err {
        StatementError::Error(
            crate::Error::FeatureNotSupported { .. }
            | crate::Error::NotInTransactionBlock { .. }
            | crate::Error::ReadOnlyTransaction { .. }
            | crate::Error::CrdtApplyForbiddenInTransaction
            | crate::Error::BadRequest { .. }
            // A DDL refusal, or the error of a trigger body that aborted the
            // statement before its commit.
            | crate::Error::Ddl(_)
            | crate::Error::RejectedAuthz { .. }
            | crate::Error::RejectedConstraint { .. }
            | crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::RejectedConstraint {
                ..
            }),
        )
        | StatementError::Rejected(Some(
            crate::bridge::envelope::ErrorCode::RejectedConstraint { .. },
        ))
        | StatementError::TenantIsolation => {
            RunnerError::admission(at, full_sql, RunnerCause::Statement(stmt_err))
        }
        StatementError::Response(resp)
            if matches!(
                resp.error_code.as_deref(),
                Some(crate::bridge::envelope::ErrorCode::RejectedConstraint { .. })
            ) =>
        {
            RunnerError::admission(at, full_sql, RunnerCause::Statement(stmt_err))
        }
        _ => RunnerError::execution(at, full_sql, RunnerCause::Statement(stmt_err)),
    }
}
