// SPDX-License-Identifier: BUSL-1.1

//! Which plans store a row that a subquery `CHECK` judges.

use nodedb_physical::physical_plan::{KvOp, written_collections};
use nodedb_physical::physical_task::PhysicalTask;

use super::index::subquery_checks;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::shared::sql::staging_predicates::{
    StagedWriteShape, stageable_write_shape,
};
use crate::control::server::shared::write_admission::plan_is_write;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// The collections `plan` stores a post-image in, database-qualified. Empty
/// for a read, a delete, a truncate, and a write that changes no row value.
pub(super) fn row_writing_collections(plan: &PhysicalPlan) -> Vec<String> {
    let stores_rows = match stageable_write_shape(plan) {
        Some(StagedWriteShape::Delete | StagedWriteShape::Truncate) => false,
        // A TTL change keeps the row, and an edge or an array cell is no row.
        Some(_) => !matches!(
            plan,
            PhysicalPlan::Kv(KvOp::Expire { .. } | KvOp::Persist { .. })
                | PhysicalPlan::Graph(_)
                | PhysicalPlan::Array(_)
        ),
        None => plan_is_write(plan),
    };
    if !stores_rows {
        return Vec::new();
    }
    match plan {
        // The source row leaves its collection. The destination row is stored.
        PhysicalPlan::Kv(KvOp::TransferItem {
            dest_collection, ..
        }) => vec![dest_collection.to_string()],
        _ => written_collections(std::slice::from_ref(plan)),
    }
}

/// Whether `plan` stores a row in a collection with a subquery `CHECK`.
pub(crate) fn writes_subquery_checked_row(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    plan: &PhysicalPlan,
) -> crate::Result<bool> {
    for collection in row_writing_collections(plan) {
        if subquery_checks(state, database_id, tenant_id, &collection)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a task of `tasks` stores a row in a collection with a subquery
/// `CHECK`. Such a statement runs in a transaction: its values are read at
/// the transaction's snapshot, and COMMIT refuses it when they changed.
pub(crate) fn tasks_write_subquery_checked_row(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<bool> {
    for task in tasks {
        if writes_subquery_checked_row(state, task.database_id, task.tenant_id, &task.plan)? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Refuse a write no staged statement carries: it reaches the Data Plane
/// without the values of its collection's subquery `CHECK`.
pub(crate) fn refuse_unjudged_write(
    state: &SharedState,
    task: &PhysicalTask,
    route: &str,
) -> crate::Result<()> {
    if !writes_subquery_checked_row(state, task.database_id, task.tenant_id, &task.plan)? {
        return Ok(());
    }
    Err(crate::Error::FeatureNotSupported {
        detail: format!(
            "{route} cannot write '{}': a CHECK constraint of the collection reads a subquery. \
             Write the rows with INSERT, UPSERT, UPDATE or MERGE",
            task.plan.collection().unwrap_or_default()
        ),
    })
}

#[cfg(test)]
#[path = "written_rows_tests.rs"]
mod tests;
