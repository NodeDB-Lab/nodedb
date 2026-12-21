// SPDX-License-Identifier: BUSL-1.1

//! Transaction staging-overlay teardown on the current vShard leader.

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

use crate::control::state::SharedState;

use super::deadline;
use super::leader_forward::dispatch_overlay_meta_op;
use super::outcome::TxnDataPlane;

/// Release a transaction's staging overlay on the vShard's current leader.
///
/// The drop runs on its own node-default deadline. Its statement can have
/// timed out, and that dead deadline refuses every send before it runs.
pub(super) async fn drop_txn_overlay(
    state: &SharedState,
    dp: &impl TxnDataPlane,
    tenant_id: crate::types::TenantId,
    vshard_id: crate::types::VShardId,
    txn_id: crate::types::TxnId,
) -> crate::Result<()> {
    let _cleanup = deadline::enter_cleanup(state.tuning.network.default_deadline_secs);
    let task = PhysicalTask {
        tenant_id,
        vshard_id,
        database_id: crate::types::DatabaseId::DEFAULT,
        plan: PhysicalPlan::Meta(MetaOp::DropTxnOverlay { txn_id }),
        post_set_op: PostSetOp::None,
        txn_id: Some(txn_id),
    };
    dispatch_overlay_meta_op(state, dp, task).await.map(|_| ())
}

#[cfg(test)]
#[path = "overlay_drop_tests.rs"]
mod tests;
