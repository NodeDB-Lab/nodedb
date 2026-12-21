// SPDX-License-Identifier: BUSL-1.1

//! Execution conversion: a pure planning pass per plan, with an async bind
//! step that resolves every surrogate the pass needs before its tasks leave.
//!
//! Conversion stays a synchronous, deterministic function of the plan and
//! the resolved answers, so a plan converted again has the same structure.
//! Every draw and every request to a key's home is awaited here, and none
//! blocks a runtime worker, on any runtime flavor.

use nodedb_physical::physical_task::PhysicalTask;
use nodedb_sql::types::SqlPlan;

use super::super::convert::{ConvertContext, convert_plan};
use super::cache::SurrogateMisses;
use super::resolve::{prefetch_plan_surrogates, resolve_misses};
use crate::types::TenantId;

/// Convert `plans` to physical tasks with every surrogate they use resolved.
///
/// The keys read off the plans resolve first, in one pass. Each plan then
/// converts in order. A pass that records a miss is converted again once the
/// miss resolves, so a key the up-front read does not derive still resolves
/// without a synchronous request. Plans convert one at a time, so a plan
/// that persists catalog state converts once, before the plans after it.
pub async fn convert_bound(
    plans: &[SqlPlan],
    tenant_id: TenantId,
    ctx: &mut ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    ctx.prefetched = prefetch_plan_surrogates(plans, ctx).await?;
    let converted = convert_resolving_misses(plans, tenant_id, ctx).await;
    // The kept array keys are keyed by the address of `plans`' rows, which
    // stays valid only while `plans` is borrowed here.
    ctx.prefetched.forget_array_keys();
    converted
}

/// Convert each of `plans` with the answers `ctx` holds, resolving the misses
/// of each pass and converting that plan again until a pass records none.
pub(super) async fn convert_resolving_misses(
    plans: &[SqlPlan],
    tenant_id: TenantId,
    ctx: &mut ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let mut tasks = Vec::new();
    for plan in plans {
        tasks.extend(convert_plan_bound(plan, tenant_id, ctx).await?);
    }
    Ok(tasks)
}

async fn convert_plan_bound(
    plan: &SqlPlan,
    tenant_id: TenantId,
    ctx: &mut ConvertContext,
) -> crate::Result<Vec<PhysicalTask>> {
    let mark = ctx.prefetched.fresh_mark();
    let mut resolved: Option<SurrogateMisses> = None;
    loop {
        // A pass with misses planned placeholders, so its result, an error
        // included, is replaced by the next pass.
        let converted = convert_plan(plan, tenant_id, ctx);
        let misses = ctx.prefetched.take_misses();
        if misses.is_empty() {
            return converted;
        }
        drop(converted);
        // Each pass asks only for keys no earlier pass resolved. The same
        // misses twice means the answers do not reach conversion.
        if resolved.as_ref() == Some(&misses) {
            return Err(crate::Error::Internal {
                detail: format!(
                    "surrogate bind: conversion asked again for the keys of {} after they \
                     resolved",
                    misses.collection_names()
                ),
            });
        }
        ctx.prefetched.rewind_fresh(&mark);
        resolve_misses(ctx, &misses).await?;
        resolved = Some(misses);
    }
}

#[cfg(test)]
#[path = "bind_tests.rs"]
mod tests;
