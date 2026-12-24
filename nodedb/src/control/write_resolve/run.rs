// SPDX-License-Identifier: BUSL-1.1

//! The one resolve -> apply -> propose -> retry-on-drift loop.

use nodedb_types::TenantId;
use tracing::Instrument;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::control::server::shared::authorization::AuthorizedTask;
use crate::control::server::shared::clone_write::CloneCheckedTask;
use crate::control::state::SharedState;
use crate::types::TraceId;

use super::propose::{ProposeOutcome, propose_resolved};
use super::resolver::{EngineWriteResolver, WriteResolveContext};

/// Attempts before a resolution that keeps drifting under concurrent writes
/// is reported rather than retried forever.
pub const MAX_WRITE_RESOLVE_RETRIES: u32 = 8;

/// Resolve a clone-checked write inside a [`CloneCheckedTask`], holding its
/// descriptor lease across the resolve and propose steps.
pub async fn resolve_checked_write(
    state: &SharedState,
    checked: CloneCheckedTask,
    resolver: Box<dyn EngineWriteResolver>,
    trace_id: TraceId,
) -> crate::Result<Response> {
    let (authorized, _lease) = checked.into_parts();
    run_authorized_write_resolve_traced(state, authorized, resolver, trace_id).await
}

/// Consume an authorized, governed, replicated predicate write at the
/// orchestration boundary with a traced span for correlation.
pub async fn run_authorized_write_resolve_traced(
    state: &SharedState,
    authorized: AuthorizedTask,
    resolver: Box<dyn EngineWriteResolver>,
    trace_id: TraceId,
) -> crate::Result<Response> {
    let user_roles = authorized.identity().role_names();
    let task = authorized.into_physical_task();
    let ctx = WriteResolveContext {
        tenant_id: task.tenant_id,
        database_id: task.database_id,
        trace_id,
    };
    let span = tracing::info_span!(
        "write_resolve",
        trace_id = %trace_id,
        tenant_id = ctx.tenant_id.as_u64(),
        database_id = ctx.database_id.as_u64(),
        collection = resolver.collection(),
    );
    run_write_resolve(state, ctx, &*resolver, &user_roles)
        .instrument(span)
        .await
        .map_err(|e| surface_policy_refusal(e, ctx.tenant_id))
}

/// Consume an authorized, governed, replicated predicate write at the
/// orchestration boundary. `resolver` is built by the caller via
/// [`super::resolver_for_plan`] after clone-write interception, never rebuilt here.
pub async fn run_authorized_write_resolve(
    state: &SharedState,
    authorized: AuthorizedTask,
    resolver: Box<dyn EngineWriteResolver>,
) -> crate::Result<Response> {
    run_authorized_write_resolve_traced(state, authorized, resolver, TraceId::ZERO).await
}

/// Drive `resolver` through resolve -> apply -> propose, re-resolving on
/// concurrent drift up to [`MAX_WRITE_RESOLVE_RETRIES`]. The proposed entry
/// carries `user_roles`, the roles of the identity that wrote the write.
pub async fn run_write_resolve(
    state: &SharedState,
    ctx: WriteResolveContext,
    resolver: &dyn EngineWriteResolver,
    user_roles: &[String],
) -> crate::Result<Response> {
    let mut attempt: u32 = 0;
    loop {
        let resolve_op = resolver.build_resolve_op();
        let resolved = resolver.resolve(state, ctx, resolve_op).await?;
        let resolved_plan = resolver.apply(resolved)?;

        #[cfg(feature = "failpoints")]
        crate::control::fail_gate::before_resolved_propose(state.node_id, resolver.collection())
            .await;

        let vshard_id = resolver.vshard(ctx.database_id)?;
        match propose_resolved(
            state,
            ctx,
            resolver.collection(),
            vshard_id,
            resolved_plan,
            user_roles,
        )
        .await?
        {
            ProposeOutcome::Applied(response) => return Ok(response),
            ProposeOutcome::RetryRequired => {
                attempt += 1;
                if attempt > MAX_WRITE_RESOLVE_RETRIES {
                    return Err(crate::Error::OllpExhausted {
                        retries: MAX_WRITE_RESOLVE_RETRIES.min(u8::MAX as u32) as u8,
                        cause: crate::OllpExhaustedCause::PredicateDrift,
                    });
                }
            }
        }
    }
}

/// Turn the Data Plane's `Error::DataPlane` policy refusal into the same
/// `RejectedAuthz` a directly dispatched statement returns, so SQLSTATE and
/// message stay identical either way.
pub(super) fn surface_policy_refusal(error: crate::Error, tenant_id: TenantId) -> crate::Error {
    match error {
        crate::Error::DataPlane(ErrorCode::RejectedAuthz { resource }) => {
            crate::Error::RejectedAuthz {
                tenant_id,
                resource,
            }
        }
        other => other,
    }
}
