// SPDX-License-Identifier: BUSL-1.1

//! Admit an authorized task to the gateway: resolve it here, or route it.
//!
//! Some writes cannot travel as a bare plan. Their rows depend on stored
//! state (a KV predicate UPDATE/DELETE, a conditional insert), or their RLS
//! write policy is decided per row. `write_resolve::resolver_for_plan` names
//! them. The node that owns the group has no writing identity to decide the
//! policy against, and the log record must name the rows. So the gateway
//! resolves such a write on this node, under the authorized identity, and
//! proposes the resolved write. The owner's receive side refuses the bare
//! plan.

use crate::Error;
use crate::bridge::envelope::Response;
use crate::control::lease::QueryLeaseScope;
use crate::control::server::shared::clone_write::CloneCheckedTask;
use crate::control::state::SharedState;
use crate::control::write_resolve::{resolver_for_plan, run_authorized_write_resolve_traced};
use crate::types::VShardId;
use nodedb_physical::physical_plan::PhysicalPlan;

use super::core::{QueryContext, authorized_plan_for_context};
use super::outcome::GatewayOutcome;

/// What the gateway does with one authorized task.
pub(super) enum Admitted {
    /// The write resolved and committed here. Carries its outcome.
    Resolved(GatewayOutcome),
    /// Route `plan`. A write carries `user_roles` to every replica. The
    /// caller holds `lease` until the plan's outcome returns.
    Route {
        plan: Box<PhysicalPlan>,
        user_roles: Vec<String>,
        lease: QueryLeaseScope,
    },
}

/// Resolve `checked` on this node when its plan must resolve before it is
/// proposed, or hand back the plan to route.
///
/// A transaction's write stages on its owner and is logged at COMMIT, so it
/// always routes.
pub(super) async fn admit(
    shared: &SharedState,
    ctx: &QueryContext,
    checked: CloneCheckedTask,
) -> Result<Admitted, Error> {
    let resolver = if ctx.txn_id.is_none() && checked.txn_id().is_none() {
        resolver_for_plan(checked.plan())
    } else {
        None
    };
    let Some(resolver) = resolver else {
        let (plan, user_roles, lease) = authorized_plan_for_context(ctx, checked)?;
        return Ok(Admitted::Route {
            plan: Box::new(plan),
            user_roles,
            lease,
        });
    };
    if checked.tenant_id() != ctx.tenant_id || checked.database_id() != ctx.database_id {
        return Err(Error::Internal {
            detail: "authorized task scope does not match gateway query context".into(),
        });
    }
    let vshard_id = checked.vshard_id();
    // The lease lives until the resolved write commits.
    let (authorized, _lease) = checked.into_parts();
    let response =
        run_authorized_write_resolve_traced(shared, authorized, resolver, ctx.trace_id).await?;
    Ok(Admitted::Resolved(resolved_outcome(vshard_id, response)))
}

/// The outcome of a resolved write, shaped as a local route's outcome.
fn resolved_outcome(vshard_id: VShardId, response: Response) -> GatewayOutcome {
    GatewayOutcome {
        payloads: vec![response.payload.to_vec()],
        shard_watermarks: vec![(vshard_id, response.watermark_lsn)],
        read_vshards: response.read_vshards,
        not_found: false,
        point_not_found: false,
    }
}
