// SPDX-License-Identifier: BUSL-1.1

//! Which task sets take the recon coordinator.

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PhysicalTask;

use crate::Error;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::is_dependent_predicate;

/// Detect whether `tasks` carry a dependent predicate or a TRUNCATE on an
/// implicit-edge-bearing collection, requiring the edge recon path.
///
/// Returns `Some((collection, database_id))` of the FIRST dependent-predicate
/// task (`BulkUpdate`/`BulkDelete`) or TRUNCATE whose target collection has
/// `has_implicit_edges` set in the catalog, else `None`.
///
/// A genuine catalog READ error propagates as a typed [`crate::Error`]:
/// misrouting a delete on a real I/O fault will silently skip edge cleanup
/// (dangling edges). An ABSENT catalog (`None`) or absent collection row
/// (`Ok(None)`) is treated as non-edge-bearing and yields `None`.
///
/// This does NOT check the not-in-transaction-block or registry-available
/// guards — those differ per protocol / are session-state concerns and stay at
/// the call sites.
pub fn plan_needs_implicit_edge_recon(
    state: &SharedState,
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
) -> crate::Result<Option<(String, DatabaseId)>> {
    let catalog = state.credentials.catalog();
    for dep_task in tasks.iter().filter(|t| is_edge_recon_plan(&t.plan)) {
        // Every edge recon plan names its database-qualified collection.
        let coll = dep_task
            .plan
            .collection()
            .ok_or_else(|| Error::Internal {
                detail: "internal invariant break: an edge recon plan names no collection".into(),
            })?
            .to_owned();
        let db = dep_task.database_id;
        // The plan names the collection database-qualified. The catalog keys
        // collections by the bare name.
        let bare = nodedb_types::CollectionKey::from_qualified_str(db, &coll)?.name();
        let edge_bearing = catalog
            .get_collection(db, tenant_id.as_u64(), bare)?
            .is_some_and(|c| c.has_implicit_edges);
        if edge_bearing {
            return Ok(Some((coll, db)));
        }
    }
    Ok(None)
}

/// The database an edge recon runs under: the one the recon gate approved,
/// or the first recon task's when the caller ran no gate.
pub fn recon_database_of(
    matched: Option<DatabaseId>,
    tasks: &[PhysicalTask],
) -> Option<DatabaseId> {
    matched.or_else(|| {
        tasks
            .iter()
            .find(|t| is_edge_recon_plan(&t.plan))
            .map(|t| t.database_id)
    })
}

/// [`recon_database_of`] for a route that fires on any recon plan, not only an
/// edge-bearing one. An edge-bearing task's database wins over an earlier
/// plain task's, as at the gate.
pub fn edge_recon_database(
    state: &SharedState,
    tasks: &[PhysicalTask],
    tenant_id: TenantId,
) -> crate::Result<Option<DatabaseId>> {
    let matched = plan_needs_implicit_edge_recon(state, tasks, tenant_id)?.map(|(_, db)| db);
    Ok(recon_database_of(matched, tasks))
}

/// Whether `plan` takes the edge recon path when its collection is
/// edge-bearing: a dependent predicate write, a CRDT document delete, or a
/// TRUNCATE.
pub fn is_edge_recon_plan(plan: &PhysicalPlan) -> bool {
    is_dependent_predicate(plan)
        || super::dependent_recon_crdt::is_crdt_doc_delete(plan)
        || super::edge_truncate::is_truncate(plan)
}

#[cfg(test)]
#[path = "dependent_recon_gate_tests.rs"]
mod tests;
