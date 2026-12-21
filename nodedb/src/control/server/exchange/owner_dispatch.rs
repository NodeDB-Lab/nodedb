// SPDX-License-Identifier: BUSL-1.1

//! Run a plan on the node that owns its collection's vShard.

use nodedb_types::{DatabaseId, TenantId};

use crate::bridge::envelope::ErrorCode;
use crate::control::gateway::core::QueryContext;
use crate::control::state::SharedState;
use crate::types::TraceId;
use nodedb_physical::physical_plan::PhysicalPlan;

/// Run `plan` on the node that owns its vShard and return its payload.
///
/// The plan routes through the gateway like any statement: a read runs
/// where the owning group serves it, confirmed linearizable, and a write
/// goes through the owner's replicated write path.
///
/// A `NotFound` verdict returns `Error::DataPlane(ErrorCode::NotFound)`. A
/// plan that answers from several shards is refused: every caller reads one
/// owner. `caller` names the caller in that refusal.
pub(crate) async fn dispatch_to_owner(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection_qualified: &str,
    plan: PhysicalPlan,
    caller: &str,
) -> crate::Result<Vec<u8>> {
    let gateway = state.installed_gateway()?;
    let ctx = QueryContext {
        tenant_id,
        trace_id: TraceId::generate(),
        database_id,
        txn_id: None,
        linearizable: true,
    };
    let mut outcome = gateway.execute_internal_outcome(&ctx, plan).await?;
    if outcome.not_found {
        return Err(crate::Error::DataPlane(ErrorCode::NotFound));
    }
    if outcome.payloads.len() > 1 {
        return Err(crate::Error::Storage {
            engine: caller.to_string(),
            detail: format!(
                "plan on '{collection_qualified}' answered from {} shards; \
                 the caller reads one owner",
                outcome.payloads.len()
            ),
        });
    }
    Ok(outcome.payloads.pop().unwrap_or_default())
}

#[cfg(test)]
#[path = "owner_dispatch_tests.rs"]
mod tests;
