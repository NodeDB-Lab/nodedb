// SPDX-License-Identifier: BUSL-1.1

//! What a write resolves on its proposer before its record exists.
//!
//! A record is a Raft entry, a sequenced Calvin transaction, or a WAL record.
//! Every install applies it, so every value an install would compute
//! differently is computed here, once: a volatile DEFAULT binds into the
//! body, a timeseries ingest resolves to its rows, and a columnar update that
//! assigns a primary-key column resolves to its rows and their surrogates. A KV write's declared
//! columns resolve in place on the plan its proposer owns, before this runs.

use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::state::SharedState;

use super::columnar_keys::resolve_key_update;
use super::resolver::WriteResolveContext;
use super::timeseries::{resolve_ingest_for_log, resolve_ingest_tasks_for_log};
use super::volatile_defaults::bind_volatile_defaults;

/// The plan a record carries in place of `plan`, or `None` when `plan` goes
/// on the record as it is.
pub(crate) async fn resolve_for_log(
    state: &SharedState,
    ctx: WriteResolveContext,
    vshard_id: crate::types::VShardId,
    plan: &PhysicalPlan,
) -> crate::Result<Option<PhysicalPlan>> {
    let bound = bind_volatile_defaults(state, ctx.tenant_id, ctx.database_id, plan)?;
    let current = bound.as_ref().unwrap_or(plan);
    if let Some(resolved) = resolve_key_update(state, ctx, current).await? {
        return Ok(Some(resolved));
    }
    match resolve_ingest_for_log(state, ctx, vshard_id, current).await? {
        Some(resolved) => Ok(Some(resolved)),
        None => Ok(bound),
    }
}

/// `tasks` as a sequenced transaction carries them, or `None` when every
/// task goes on it as it is. Every replica applies a sequenced transaction on
/// its own, so the submitting node resolves each task first.
///
/// No stage ran for `tasks`: a timeseries ingest into a collection with a
/// subquery `CHECK` is refused. See [`resolve_staged_tasks_for_log`].
pub(crate) async fn resolve_tasks_for_log(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<Option<Vec<PhysicalTask>>> {
    resolve_all(state, tasks, false).await
}

/// [`resolve_tasks_for_log`] for the buffered writes a COMMIT flushes. The
/// stage of each statement judged every subquery `CHECK` of its rows, and a
/// write to such a collection buffers only through its stage.
pub(crate) async fn resolve_staged_tasks_for_log(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<Option<Vec<PhysicalTask>>> {
    resolve_all(state, tasks, true).await
}

async fn resolve_all(
    state: &SharedState,
    tasks: &[PhysicalTask],
    subquery_checks_judged: bool,
) -> crate::Result<Option<Vec<PhysicalTask>>> {
    let mut bound: Option<Vec<PhysicalTask>> = None;
    for (index, task) in tasks.iter().enumerate() {
        let defaults = bind_volatile_defaults(state, task.tenant_id, task.database_id, &task.plan)?;
        let ctx = WriteResolveContext {
            tenant_id: task.tenant_id,
            database_id: task.database_id,
            trace_id: crate::types::TraceId::ZERO,
        };
        let moved = resolve_key_update(state, ctx, defaults.as_ref().unwrap_or(&task.plan)).await?;
        let Some(plan) = moved.or(defaults) else {
            continue;
        };
        let all = bound.get_or_insert_with(|| tasks.to_vec());
        if let Some(slot) = all.get_mut(index) {
            slot.plan = plan;
        }
    }
    let current = bound.as_deref().unwrap_or(tasks);
    match resolve_ingest_tasks_for_log(state, current, subquery_checks_judged).await? {
        Some(resolved) => Ok(Some(resolved)),
        None => Ok(bound),
    }
}
