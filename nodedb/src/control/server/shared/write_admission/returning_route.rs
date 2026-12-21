// SPDX-License-Identifier: BUSL-1.1

//! Whether a data-group leader's write gate sends an entry to the Calvin
//! sequencer because its `RETURNING` list can fail.
//!
//! The direct path commits a write first and evaluates its list after, so an
//! error in the list arrives after the write is stored. Every protocol sends
//! a client write whose list can fail through Calvin before it proposes. The
//! gate is the backstop for every other path: a client entry whose contract
//! can fail routes, whatever proposed it, and its participant evaluates the
//! list before it votes. A list that cannot fail proposes as sent.
//!
//! The decision is the protocols' own (`plan_returning_can_fail`), under
//! this leader's response limits. A proposer on this node runs the gate in
//! its own task, so the columns its statement announced count. A forwarded
//! entry carries no announced columns, and the list's own names stand in.
//!
//! An entry a mirror's applier proposed never routes: its source already
//! committed it. An entry of any other source carries no client contract.
//! No route carries a restore id, so a restore entry never routes.

use crate::control::server::shared::statement_exec::fallible_returning::plan_returning_can_fail;
use crate::control::state::SharedState;
use crate::control::wal_replication::ReplicatedEntry;
use crate::event::EventSource;
use crate::types::TenantId;
use nodedb_physical::physical_plan::PhysicalPlan;

/// Whether `entry`, whose decoded write is `plan` of `tenant_id`, routes to
/// the Calvin sequencer because its `RETURNING` contract can fail.
pub(super) fn routes_for_returning(
    state: &SharedState,
    entry: &ReplicatedEntry,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
) -> bool {
    entry.mirror.is_none()
        && entry.restore_id == 0
        && matches!(EventSource::from(entry.event_source), EventSource::User)
        && plan_returning_can_fail(state, tenant_id, plan)
}

#[cfg(test)]
#[path = "returning_route_tests.rs"]
mod tests;
