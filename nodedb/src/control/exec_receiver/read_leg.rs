// SPDX-License-Identifier: BUSL-1.1

//! The serving half of a linearizable read leg sent by another node.

use std::time::Duration;

use nodedb_cluster::rpc_codec::{ExecuteRequest, TypedClusterError};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::gateway::read_leg::confirm_local_read;
use crate::control::server::shared::write_admission::plan_is_write;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::support::execution_error_to_typed;

/// Confirm a linearizable read leg on this node before it reads.
///
/// `read_groups` comes from the coordinator. It is empty unless the leg is a
/// linearizable read, and a write ignores it: Raft orders writes.
pub(super) async fn confirm_read_leg(
    state: &SharedState,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
    read_groups: &[u64],
    budget: Duration,
) -> Result<(), TypedClusterError> {
    if read_groups.is_empty() || plan_is_write(plan) {
        return Ok(());
    }
    let budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX);
    confirm_local_read(state, database_id, plan, read_groups, budget_ms)
        .await
        .map_err(execution_error_to_typed)
}

/// The gate every received read passes before it scans: the linearizable
/// confirm, then the wait for this node to install every version at or below
/// the read's cut. Both share the one instant of the coordinator's budget.
pub(super) async fn read_gate(
    state: &SharedState,
    database_id: DatabaseId,
    plan: &PhysicalPlan,
    req: &ExecuteRequest,
    hop_deadline: crate::control::server::shared::session::StatementDeadline,
) -> Result<(), TypedClusterError> {
    confirm_read_leg(
        state,
        database_id,
        plan,
        &req.read_groups,
        hop_deadline.remaining(),
    )
    .await?;
    let cut_groups = crate::control::read_cut::cut_read_groups(
        state,
        database_id,
        plan,
        req.vshard_id.map(|vshard| vshard.as_u32()),
    )
    .map_err(execution_error_to_typed)?;
    crate::control::read_cut::await_read_cut(state, plan, &cut_groups, hop_deadline)
        .await
        .map_err(execution_error_to_typed)
}
