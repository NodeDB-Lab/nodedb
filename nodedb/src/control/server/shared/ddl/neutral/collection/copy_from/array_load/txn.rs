// SPDX-License-Identifier: BUSL-1.1

//! The transaction an array bulk load runs in.
//!
//! Inside a transaction block every chunk stages into the caller's transaction.
//! Outside one the load runs in an implicit transaction that commits atomically
//! when every chunk is staged and rolls back if any row or chunk is refused.

use std::future::Future;
use std::pin::Pin;

use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::session::conn_scope::scoped_system_txn;
use crate::control::trigger::statement_txn::{
    ImplicitAttempt, ImplicitRetry, begin_implicit, finish_implicit, in_block,
};

use super::dispatch::ArrayLoadCtx;

/// Boxed `Send` future returned by an array load attempt.
pub(crate) type LoadFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, DdlError>> + Send + 'a>>;

/// Run a repeatable array load (`COPY ... FROM '<path>.csv'`, `ArrayPutBatch`)
/// inside the caller's transaction block or an implicit transaction, retrying
/// serialization conflicts under [`ImplicitRetry`].
pub(crate) async fn run_array_load_in_txn<S, T>(
    ctx: &ArrayLoadCtx<'_>,
    state: &mut S,
    mut load: impl for<'a> FnMut(&'a mut S, &'a ArrayLoadCtx<'a>) -> LoadFuture<'a, T> + Send,
) -> Result<T, DdlError>
where
    S: Send,
{
    if in_block(ctx.txn_ctx) {
        return load(state, ctx).await;
    }
    let mut pacing = ImplicitRetry::new(ctx.state, true);
    loop {
        match scoped_system_txn(attempt_mut(ctx, state, &mut load)).await {
            ImplicitAttempt::Committed(value) => return Ok(value),
            ImplicitAttempt::Failed(error) => return Err(error),
            ImplicitAttempt::Conflict(conflict) => {
                if !pacing.pause().await {
                    return Err(DdlError::from(crate::Error::from(conflict)));
                }
            }
        }
    }
}

/// Run a non-repeatable array load (such as a raster fetch/decode) inside the
/// caller's transaction block or a single implicit transaction without retry.
pub(crate) async fn run_array_load_once_in_txn<S, T>(
    ctx: &ArrayLoadCtx<'_>,
    state: S,
    load: impl for<'a> FnOnce(S, &'a ArrayLoadCtx<'a>) -> LoadFuture<'a, T> + Send,
) -> Result<T, DdlError>
where
    S: Send,
{
    if in_block(ctx.txn_ctx) {
        return load(state, ctx).await;
    }
    match scoped_system_txn(attempt_once(ctx, state, load)).await {
        ImplicitAttempt::Committed(value) => Ok(value),
        ImplicitAttempt::Failed(error) => Err(error),
        ImplicitAttempt::Conflict(conflict) => Err(DdlError::from(crate::Error::from(conflict))),
    }
}

async fn attempt_mut<S, T>(
    ctx: &ArrayLoadCtx<'_>,
    state: &mut S,
    load: &mut (impl for<'a> FnMut(&'a mut S, &'a ArrayLoadCtx<'a>) -> LoadFuture<'a, T> + Send),
) -> ImplicitAttempt<T, DdlError>
where
    S: Send,
{
    let txn = match begin_implicit(ctx.state, ctx.identity) {
        Ok(txn) => txn,
        Err(error) => return ImplicitAttempt::Failed(DdlError::from(error)),
    };
    let result = match txn.txn_ctx() {
        Ok(implicit_ctx) => {
            let load_ctx = ArrayLoadCtx {
                state: ctx.state,
                identity: ctx.identity,
                database_id: ctx.database_id,
                txn_ctx: &implicit_ctx,
            };
            load(state, &load_ctx).await
        }
        Err(error) => Err(DdlError::from(error)),
    };
    finish_implicit(txn, result, DdlError::from).await
}

async fn attempt_once<S, T>(
    ctx: &ArrayLoadCtx<'_>,
    state: S,
    load: impl for<'a> FnOnce(S, &'a ArrayLoadCtx<'a>) -> LoadFuture<'a, T> + Send,
) -> ImplicitAttempt<T, DdlError>
where
    S: Send,
{
    let txn = match begin_implicit(ctx.state, ctx.identity) {
        Ok(txn) => txn,
        Err(error) => return ImplicitAttempt::Failed(DdlError::from(error)),
    };
    let result = match txn.txn_ctx() {
        Ok(implicit_ctx) => {
            let load_ctx = ArrayLoadCtx {
                state: ctx.state,
                identity: ctx.identity,
                database_id: ctx.database_id,
                txn_ctx: &implicit_ctx,
            };
            load(state, &load_ctx).await
        }
        Err(error) => Err(DdlError::from(error)),
    };
    finish_implicit(txn, result, DdlError::from).await
}
