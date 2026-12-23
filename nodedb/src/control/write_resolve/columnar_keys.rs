// SPDX-License-Identifier: BUSL-1.1

//! Resolve a columnar `UPDATE` that assigns a primary-key column outside the
//! resolve-and-propose loop: inside a transaction block, and on a record that
//! more than one write shares.

use nodedb_physical::physical_plan::ColumnarOp;
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::TxnId;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::calvin::predicate::predicate_class_for_filters;
use crate::control::state::SharedState;
use crate::types::TraceId;

use super::columnar::{ResolveView, columnar_resolver};
use super::resolver::{EngineWriteResolver, WriteResolveContext};
use super::run::surface_policy_refusal;

/// The resolved form of `task` when it is an `UPDATE` of a transaction block
/// that assigns a primary-key column, with the predicate class of its retry
/// budget. `None` for any other task.
///
/// The rows are the ones the block sees at the task's system time, with its
/// staged writes on top. A row that vanishes before the write stages answers
/// `OllpRetryRequired`, and the caller resolves again.
pub(crate) async fn resolve_block_key_update(
    state: &SharedState,
    task: &PhysicalTask,
    txn_id: TxnId,
) -> crate::Result<Option<(PhysicalPlan, u64)>> {
    let PhysicalPlan::Columnar(
        op @ ColumnarOp::Update {
            collection,
            filters,
            system_time,
            assigns_key: true,
            ..
        },
    ) = &task.plan
    else {
        return Ok(None);
    };
    let ctx = WriteResolveContext {
        tenant_id: task.tenant_id,
        database_id: task.database_id,
        trace_id: TraceId::ZERO,
    };
    let view = ResolveView::Block {
        txn_id,
        system_time: *system_time,
    };
    let resolved = resolve_with(state, ctx, op, view).await?;
    Ok(resolved.map(|plan| {
        (
            plan,
            predicate_class_for_filters(filters, collection.as_str()),
        )
    }))
}

/// The resolved form of `plan` when it is an `UPDATE` that assigns a
/// primary-key column, or `None` for any other plan. The rows are the
/// committed ones, and the write holds their versions.
pub(super) async fn resolve_key_update(
    state: &SharedState,
    ctx: WriteResolveContext,
    plan: &PhysicalPlan,
) -> crate::Result<Option<PhysicalPlan>> {
    let PhysicalPlan::Columnar(
        op @ ColumnarOp::Update {
            assigns_key: true, ..
        },
    ) = plan
    else {
        return Ok(None);
    };
    resolve_with(state, ctx, op, ResolveView::Committed).await
}

async fn resolve_with(
    state: &SharedState,
    ctx: WriteResolveContext,
    op: &ColumnarOp,
    view: ResolveView,
) -> crate::Result<Option<PhysicalPlan>> {
    let Some(resolver) = columnar_resolver(op, view) else {
        return Ok(None);
    };
    let resolved = resolver
        .resolve(state, ctx, resolver.build_resolve_op())
        .await
        .map_err(|e| surface_policy_refusal(e, ctx.tenant_id))?;
    resolver.apply(resolved).map(Some)
}
