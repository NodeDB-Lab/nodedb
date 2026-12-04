// SPDX-License-Identifier: BUSL-1.1

//! `TRUNCATE ... RESTART IDENTITY` sequence resets: at COMMIT for a buffered
//! truncate, and right after gateway dispatch for autocommit.
//!
//! Inside a transaction the truncate is staged, so its sequences restart only
//! once COMMIT has made the truncate durable. A `ROLLBACK` leaves every
//! sequence where it was. Autocommit restarts them right after dispatch
//! instead (`pgwire::handler::routing::dispatch_loop`, `shared::statement_exec`,
//! `http::routes::query::materialized::shape`, `http::routes::query::ndjson`,
//! `http::routes::ws_rpc::execute_sql`).

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::sequence::error_map::sequence_error_to_error;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// Reset the sequences of every collection a buffered
/// `TRUNCATE ... RESTART IDENTITY` names, whichever engine stores it
/// (`PhysicalPlan::truncate_target`). Called after every abort branch of
/// the commit has returned.
///
/// The commit already holds the truncate, so an error here cannot fail it. The
/// report names it instead. A counter that stayed ahead repeats no value.
pub(super) fn restart_truncated_identities(
    state: &SharedState,
    tenant_id: TenantId,
    buffered: &[PhysicalTask],
) {
    for task in buffered {
        if let Some((collection, true)) = task.plan.truncate_target()
            && let Err(error) = state.sequence_registry.restart_sequences_for_collection(
                task.database_id.as_u64(),
                tenant_id.as_u64(),
                collection.as_str(),
            )
        {
            crate::diag::sequence_restart_failed(
                &error.to_string(),
                task.database_id.as_u64(),
                tenant_id.as_u64(),
                collection.as_str(),
            );
        }
    }
}

/// Reset the sequences of `collection` after an autocommit
/// `TRUNCATE ... RESTART IDENTITY` succeeded, mapping registry refusals to the
/// statement error surface.
pub(crate) fn restart_collection_identity(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
) -> crate::Result<()> {
    state
        .sequence_registry
        .restart_sequences_for_collection(database_id.as_u64(), tenant_id.as_u64(), collection)
        .map_err(|error| sequence_error_to_error(collection, error))
}

/// Reset the sequences of the collection `plan` truncates with
/// `RESTART IDENTITY` after an autocommit dispatch succeeded.
pub(crate) fn restart_plan_identity(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
) -> crate::Result<()> {
    let Some((collection, true)) = plan.truncate_target() else {
        return Ok(());
    };
    restart_collection_identity(state, database_id, tenant_id, collection.as_str())
}
