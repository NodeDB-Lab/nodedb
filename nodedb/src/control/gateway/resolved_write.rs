// SPDX-License-Identifier: BUSL-1.1

//! Send a write resolved on this node to the node that leads its group.

use crate::Error;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::core::{Gateway, QueryContext};
use super::outcome::GatewayOutcome;

impl Gateway {
    /// Route a resolved write to its group's leader, which proposes it.
    ///
    /// `write_resolve` decides a governed write on the node that received it
    /// and builds a plan that names its rows. A node outside the write's
    /// group cannot propose to that group, so the plan routes like any write.
    /// The plan carries no live write predicate: the resolve decided the
    /// policy on each row. The entry carries `user_roles`, the roles of the
    /// identity that wrote the statement, so every replica judges a
    /// role-guarded transition as a local propose does.
    pub(crate) async fn execute_resolved_write(
        &self,
        ctx: &QueryContext,
        plan: PhysicalPlan,
        user_roles: &[String],
    ) -> Result<GatewayOutcome, Error> {
        self.execute_plan_outcome(ctx, plan, user_roles).await
    }
}
