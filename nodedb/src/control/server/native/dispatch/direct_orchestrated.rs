// SPDX-License-Identifier: BUSL-1.1

//! Direct operations that orchestrate on the Control Plane before reaching the
//! Data Plane: governed-predicate writes and invariant enforcement for
//! bulk DML plans that must enter implicit transactions.

use nodedb_types::protocol::NativeResponse;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::VShardId;
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use super::response::data_plane_response_to_native;
use super::{DispatchCtx, error_to_native};

/// A task carrying `plan` with no post-set op and no transaction.
fn bare_task(ctx: &DispatchCtx<'_>, plan: &PhysicalPlan, vshard_id: VShardId) -> PhysicalTask {
    PhysicalTask {
        tenant_id: ctx.tenant_id(),
        vshard_id,
        database_id: ctx.database_id(),
        plan: plan.clone(),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// Run `plan` on the Control Plane when it needs orchestration there.
///
/// Returns `None` when the plan dispatches as a single Data Plane op.
pub(super) async fn dispatch_orchestrated(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    plan: &PhysicalPlan,
    vshard_id: VShardId,
) -> Option<NativeResponse> {
    let tenant_id = ctx.tenant_id();

    if matches!(
        plan,
        PhysicalPlan::Document(
            DocumentOp::InsertSelect { .. }
                | DocumentOp::Merge {
                    resolved_inserts: None,
                    ..
                }
                | DocumentOp::UpdateFromJoin {
                    source_rows: None,
                    ..
                }
        )
    ) {
        return Some(error_to_native(
            seq,
            &crate::Error::Internal {
                detail: "autocommit INSERT ... SELECT / MERGE / UPDATE ... FROM must execute \
                         inside an implicit transaction"
                    .into(),
            },
        ));
    }

    // A governed predicate runs clone-write interception and authorization FIRST,
    // then resolves to a concrete row set — see `control::write_resolve`.
    if crate::control::write_resolve::resolver_for_plan(plan).is_some() {
        let emitter = crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(
            &ctx.state.audit,
        ));
        let checked = match crate::control::server::shared::clone_write::intercept_and_authorize(
            crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                state: ctx.state,
                task: bare_task(ctx, plan, vshard_id),
                identity: ctx.identity,
                tenant_id,
                permissions: &ctx.state.permissions,
                roles: &ctx.state.roles,
                emitter: &emitter,
            },
        )
        .await
        {
            Ok(crate::control::server::shared::clone_write::CloneCheckedOutcome::Handled(resp)) => {
                return Some(data_plane_response_to_native(ctx, seq, plan, &resp).await);
            }
            Ok(crate::control::server::shared::clone_write::CloneCheckedOutcome::Proceed(
                checked,
            )) => checked,
            Err(error) => return Some(error_to_native(seq, &error)),
        };
        let _request = ctx.state.tenant_request_guard(tenant_id);
        let resolved_plan = checked.plan().clone();
        let result = if let Some(resolver) =
            crate::control::write_resolve::resolver_for_plan(&resolved_plan)
        {
            crate::control::write_resolve::resolve_checked_write(
                ctx.state,
                checked,
                resolver,
                crate::types::TraceId::ZERO,
            )
            .await
        } else {
            crate::control::server::dispatch_utils::dispatch_authorized_durable_write(
                ctx.state,
                checked,
                crate::types::TraceId::ZERO,
            )
            .await
        };
        return Some(match result {
            Ok(resp) => data_plane_response_to_native(ctx, seq, &resolved_plan, &resp).await,
            Err(e) => error_to_native(seq, &e),
        });
    }

    None
}
