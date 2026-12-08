// SPDX-License-Identifier: BUSL-1.1

//! Multi-statement native SQL batch execution (both idle implicit batches and
//! session-bound / explicit transaction batches).

use std::sync::Arc;

use nodedb_sql::txn_control::classify as classify_txn_control;
use nodedb_types::TraceId;
use nodedb_types::protocol::NativeResponse;
use nodedb_types::protocol::opcodes::ResponseStatus;

use crate::control::mirror::source::sync::{await_mirror_sync, commit_sync_database};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::server::shared::authorization::authorize_database;
use crate::control::server::shared::ddl;
use crate::control::server::shared::request_runner::{
    RunnerCause, RunnerError, RunnerRequest, format_statement_at, is_discard_all,
    run_multi_statement_txn, statement_opens_implicit_txn, trim_leading_comments,
};
use crate::control::server::shared::session::{
    CommitOutcome, DmlTxnCtx, TransactionState, audit_context::AuditScope, commit, lifecycle,
    pending_shard_reads,
};
use crate::control::server::shared::sql_split::Statement;
use crate::control::server::shared::statement_exec::StatementAt;
use crate::types::TenantId;

use super::sql::{aborted_block_error, handle_txn_control};
use super::sql_admin::{handle_explain, handle_set_sql, handle_show_sql, is_session_show};
use super::sql_fold::{NativeFold, statement_error_to_native};
use super::sql_planned::execute_planned;
use super::transaction::{NativeTxnDp, commit_abort_to_native};
use super::{DispatchCtx, ddl_result_to_native, error_to_native, handle_reset};

/// Execute a multi-statement native SQL request (`statements.len() > 1`).
pub(super) async fn handle_multi_statement(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    full_sql: &str,
    statements: &[Statement],
) -> NativeResponse {
    let session_active = ctx.sessions.transaction_state(ctx.peer_addr) != TransactionState::Idle;
    let has_txn_control = statements
        .iter()
        .any(|s| classify_txn_control(&s.text).is_some());
    let has_session_cmd = statements.iter().any(|s| is_native_session_stmt(&s.text));

    if !session_active && !has_txn_control && !has_session_cmd {
        let emitter = ArcAuditEmitter(Arc::clone(&ctx.state.audit));
        if let Err(error) = authorize_database(ctx.identity, ctx.database_id(), &emitter) {
            return error_to_native(seq, &crate::Error::from(error));
        }
        return match run_multi_statement_txn(RunnerRequest {
            state: ctx.state,
            identity: ctx.identity,
            scope: &ctx.scope,
            database_id: ctx.database_id(),
            trace_id: TraceId::ZERO,
            sql: full_sql,
            statements,
            allow_wrapper: false,
            session_overrides: Some((ctx.sessions, ctx.peer_addr.into())),
        })
        .await
        {
            Ok(output) => {
                let mut fold = NativeFold::default();
                fold.fold_runner_output(output);
                fold.finish(seq)
            }
            Err(err) => runner_error_to_native(seq, err, full_sql, ctx.tenant_id()),
        };
    }

    execute_native_session_batch(
        ctx,
        seq,
        full_sql,
        statements,
        session_active,
        has_txn_control,
    )
    .await
}

async fn execute_native_session_batch(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    full_sql: &str,
    statements: &[Statement],
    session_active: bool,
    has_txn_control: bool,
) -> NativeResponse {
    let lazy_implicit =
        !session_active && !has_txn_control && !statements.iter().any(|s| is_discard_all(&s.text));
    let mut opened_implicit = false;
    let mut fold = NativeFold::default();
    let total = statements.len();

    for (idx, stmt) in statements.iter().enumerate() {
        let trimmed = stmt.text.trim();
        if trimmed.is_empty() {
            continue;
        }
        let at = StatementAt::of(idx, total);

        if lazy_implicit && !opened_implicit && statement_opens_implicit_txn(trimmed) {
            if let Err(err) = lifecycle::run_begin(ctx.sessions, ctx.peer_addr.into()) {
                return attach_at(error_to_native(seq, &err), at, full_sql);
            }
            opened_implicit = true;
        }

        let frame = execute_one_session_stmt(ctx, seq, trimmed).await;
        if frame.status == ResponseStatus::Error {
            if lazy_implicit && opened_implicit {
                pending_shard_reads::record_pending(ctx.sessions, ctx.peer_addr.into());
                let dp = NativeTxnDp { state: ctx.state };
                let _ = lifecycle::run_rollback(
                    ctx.sessions,
                    ctx.peer_addr.into(),
                    ctx.identity,
                    ctx.state,
                    &dp,
                )
                .await;
            }
            return attach_at(frame, at, full_sql);
        }
        fold.fold_frame(frame);
    }

    if lazy_implicit
        && opened_implicit
        && ctx.sessions.transaction_state(ctx.peer_addr) != TransactionState::Idle
        && let Some(err_frame) = commit_implicit_native_session(ctx, seq).await
    {
        return err_frame;
    }

    fold.finish(seq)
}

async fn execute_one_session_stmt(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    sql_raw: &str,
) -> NativeResponse {
    let sql_trimmed = trim_leading_comments(sql_raw);
    if sql_trimmed.is_empty() {
        return NativeResponse::ok(seq);
    }
    let _audit = AuditScope::statement(ctx.identity, sql_trimmed);
    let upper = sql_trimmed.to_uppercase();

    if let Some(control) = classify_txn_control(sql_trimmed) {
        return handle_txn_control(ctx, seq, control).await;
    }

    if ctx.sessions.transaction_state(ctx.peer_addr) == TransactionState::Failed {
        return aborted_block_error(seq);
    }

    if upper.starts_with("SET ") {
        return handle_set_sql(ctx, seq, sql_trimmed);
    }
    if let Some(rest) = nodedb_types::strip_prefix_ascii_case_insensitive(sql_trimmed, "RESET ") {
        return handle_reset(ctx, seq, rest.trim());
    }
    if let Some(target) = nodedb_sql::classify_discard(sql_trimmed) {
        return super::sql::handle_discard(ctx, seq, target);
    }

    if is_use_database_prefix(&upper)
        && let Some(Ok(nodedb_sql::ddl_ast::NodedbStatement::Database(
            nodedb_sql::ddl_ast::DatabaseStmt::UseDatabase { name },
        ))) = nodedb_sql::ddl_ast::parse(sql_trimmed)
    {
        let txn_ctx = DmlTxnCtx {
            sessions: ctx.sessions,
            session_id: ctx.peer_addr.into(),
        };
        let dp = NativeTxnDp { state: ctx.state };
        return match crate::control::server::shared::session::use_database::use_database(
            ctx.state,
            ctx.identity,
            &txn_ctx,
            &name,
            &dp,
        )
        .await
        {
            Ok(_) => NativeResponse::status_row(seq, "USE DATABASE"),
            Err(e) => {
                ctx.sessions.fail_transaction(*ctx.peer_addr);
                crate::control::server::native::sqlstate_code::sqlstate_error(
                    seq,
                    &e.sqlstate,
                    e.message,
                )
            }
        };
    }

    let database_id = ctx
        .sessions
        .get_current_database(*ctx.peer_addr)
        .unwrap_or_else(|| ctx.database_id());
    let emitter = ArcAuditEmitter(Arc::clone(&ctx.state.audit));
    if let Err(error) = authorize_database(ctx.identity, database_id, &emitter) {
        return error_to_native(seq, &crate::Error::from(error));
    }
    let rebound_ctx;
    let ctx = if database_id != ctx.database_id() {
        rebound_ctx = DispatchCtx {
            state: ctx.state,
            identity: ctx.identity,
            scope: ctx.scope.clone().rebind_database(database_id),
            query_ctx: ctx.query_ctx,
            sessions: ctx.sessions,
            peer_addr: ctx.peer_addr,
        };
        &rebound_ctx
    } else {
        ctx
    };

    if upper.starts_with("EXPLAIN ") && !upper.starts_with("EXPLAIN TIERS ") {
        let frame = handle_explain(ctx, seq, sql_trimmed).await;
        if frame.status == ResponseStatus::Error {
            ctx.sessions.fail_transaction(ctx.peer_addr);
        }
        return frame;
    }

    let txn_ctx = DmlTxnCtx {
        sessions: ctx.sessions,
        session_id: ctx.peer_addr.into(),
    };
    if let Some(result) =
        ddl::dispatch(ctx.state, ctx.identity, sql_trimmed, database_id, &txn_ctx).await
    {
        ddl::abort_block_on_error(&txn_ctx, &result);
        return ddl_result_to_native(seq, result);
    }

    if upper.starts_with("SHOW ") && is_session_show(&upper) {
        return handle_show_sql(ctx, seq, sql_trimmed);
    }

    if let Err(e) = ctx.state.check_tenant_quota(ctx.tenant_id()) {
        return error_to_native(seq, &e);
    }

    let _request = ctx.state.tenant_request_guard(ctx.tenant_id());
    let frame = execute_planned(ctx, seq, sql_trimmed, database_id, false)
        .await
        .into_response();
    if frame.status == ResponseStatus::Error {
        ctx.sessions.fail_transaction(ctx.peer_addr);
    }
    frame
}

async fn commit_implicit_native_session(ctx: &DispatchCtx<'_>, seq: u64) -> Option<NativeResponse> {
    let dp = NativeTxnDp { state: ctx.state };
    let sync_database = commit_sync_database(ctx.state, ctx.sessions, ctx.peer_addr);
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
            if let Some(database) = sync_database
                && let Err(error) = await_mirror_sync(ctx.state, database).await
            {
                return Some(error_to_native(seq, &error));
            }
            None
        }
        CommitOutcome::RolledBack => None,
        CommitOutcome::Aborted { reason } => Some(commit_abort_to_native(seq, &reason)),
    }
}

fn is_native_session_stmt(sql: &str) -> bool {
    let trimmed = trim_leading_comments(sql);
    let upper = trimmed.to_uppercase();
    upper.starts_with("SET ")
        || upper.starts_with("RESET ")
        || is_use_database_prefix(&upper)
        || nodedb_sql::classify_discard(trimmed).is_some()
        || (upper.starts_with("EXPLAIN ") && !upper.starts_with("EXPLAIN TIERS "))
        || (upper.starts_with("SHOW ") && is_session_show(&upper))
}

pub(super) fn is_use_database_prefix(upper: &str) -> bool {
    let mut words = upper.split_whitespace();
    matches!(
        (words.next(), words.next()),
        (Some("USE"), Some("DATABASE"))
    )
}

fn runner_error_to_native(
    seq: u64,
    err: RunnerError,
    full_sql: &str,
    tenant_id: TenantId,
) -> NativeResponse {
    let inner = err.into_parts();
    let at = inner.at;
    let _ = tenant_id;
    match inner.cause {
        RunnerCause::Ddl(mut ddl) => {
            ddl.message = format_statement_at(at, full_sql, &ddl.message);
            ddl_result_to_native(seq, Err(ddl))
        }
        RunnerCause::Engine(e) => attach_at(error_to_native(seq, &e), at, full_sql),
        RunnerCause::Statement(stmt) => {
            attach_at(statement_error_to_native(seq, stmt), at, full_sql)
        }
    }
}

fn attach_at(mut frame: NativeResponse, at: Option<StatementAt>, full_sql: &str) -> NativeResponse {
    if at.is_some()
        && let Some(payload) = frame.error.as_mut()
    {
        payload.message = format_statement_at(at, full_sql, &payload.message);
    }
    frame
}
