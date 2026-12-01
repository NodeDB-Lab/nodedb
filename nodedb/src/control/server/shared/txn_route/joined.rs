// SPDX-License-Identifier: BUSL-1.1

//! Whether a statement's writes fire a body that joins its transaction.

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_physical::physical_task::PhysicalTask;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::planner::calvin::{is_dependent_predicate, is_write_plan};
use crate::control::server::shared::statement_exec::fallible_returning::orchestrated_returning_can_fail;
use crate::control::state::SharedState;
use crate::control::trigger::dml_hook::classify_dml_write;
use crate::control::trigger::statement_txn::fires_joined_body;
use crate::control::trigger::{DmlEvent, TriggerScope};

/// The trigger events a write task can fire. An `UPSERT` is an INSERT or an
/// UPDATE, decided by its probe. A `MERGE` inserts, updates and deletes.
pub(super) fn task_events(task: &PhysicalTask) -> Option<(String, Vec<DmlEvent>)> {
    let info = classify_dml_write(&task.plan)?;
    let events = match &task.plan {
        PhysicalPlan::Document(DocumentOp::Merge { .. }) => {
            vec![DmlEvent::Insert, DmlEvent::Update, DmlEvent::Delete]
        }
        _ if info.needs_existence_probe => vec![DmlEvent::Insert, DmlEvent::Update],
        _ => vec![info.event],
    };
    Some((info.collection, events))
}

/// Whether any of `tasks` fires a body that joins its statement's
/// transaction: a BEFORE, INSTEAD OF or SYNC AFTER trigger. A statement
/// outside a transaction block that does runs in an implicit transaction.
pub fn statement_fires_joined_body(state: &SharedState, tasks: &[PhysicalTask]) -> bool {
    tasks.iter().any(|task| {
        let Some((collection, events)) = task_events(task) else {
            return false;
        };
        let scope = TriggerScope {
            database_id: task.database_id,
            tenant_id: task.tenant_id,
        };
        events
            .into_iter()
            .any(|event| fires_joined_body(state, scope, &collection, event))
    })
}

/// Whether a statement outside a transaction block runs in an implicit
/// transaction. It does in six cases:
///
/// - It holds a predicate write that follows another write. A request of
///   several statements plans as one task set, and each later statement must
///   read the rows the earlier ones wrote, which only the block's staging scan
///   does.
/// - It fires a joined body.
/// - It is an `INSERT ... SELECT`, whose pages stage into an implicit
///   transaction and commit or roll back atomically.
/// - It is a `MERGE` into a collection an edge was ever written into. The
///   MERGE then stages each removed row with its node's edge tasks, and
///   COMMIT applies them together.
/// - It is an `UPDATE ... FROM` or `MERGE` that writes the source of a
///   materialized sum whose target lives on another vShard. The expansion ships
///   that balance on an `ApplyBalanceDelta` task homed on the target, and
///   COMMIT applies it with the source rows.
/// - It is an `UPDATE ... FROM` or `MERGE` whose `RETURNING` list can fail.
///   Each row it writes stages and answers from its staged image, so an error
///   in the list rolls the statement back. The statement is bounded by the
///   transaction staging budget.
///
/// A MERGE target name without its database's form is an error. The
/// fallibility of a `RETURNING` list reads the columns the statement
/// announced, so a caller runs this in their scope.
pub fn statement_needs_implicit_txn(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<bool> {
    if holds_ordered_predicate_write(tasks)
        || tasks.iter().any(|task| {
            matches!(
                &task.plan,
                PhysicalPlan::Document(DocumentOp::InsertSelect { .. })
            )
        })
        || statement_fires_joined_body(state, tasks)
        || orchestrated_returning_can_fail(state, tasks)
    {
        return Ok(true);
    }
    for task in tasks {
        if merges_into_edge_bearing(state, task)? || moves_cross_shard_sum(state, task) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a predicate write of `tasks` must read the writes ahead of it in the
/// request: it follows another predicate write or any other write. One SQL
/// statement plans at most one predicate task and no write ahead of it, so the
/// position is the statement order. The balance deltas of a settled sum follow
/// the write that moved them and do not count.
fn holds_ordered_predicate_write(tasks: &[PhysicalTask]) -> bool {
    let mut earlier_write = false;
    for task in tasks {
        if is_dependent_predicate(&task.plan) && earlier_write {
            return true;
        }
        earlier_write |= is_write_plan(&task.plan) && !is_balance_delta(&task.plan);
    }
    false
}

fn is_balance_delta(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { .. })
    )
}

/// Whether `task` is an unexpanded `INSERT ... SELECT`, `UPDATE ... FROM` or
/// `MERGE` whose written collection drives a materialized sum with a
/// cross-shard target. Its orchestrator applies on the written collection's
/// vShard alone, so it cannot move that target. A catalog read error reads
/// as a cross-shard sum, so the statement takes the transaction.
fn moves_cross_shard_sum(state: &SharedState, task: &PhysicalTask) -> bool {
    let PhysicalPlan::Document(op) = &task.plan else {
        return false;
    };
    let written = match op {
        DocumentOp::InsertSelect {
            target_collection, ..
        }
        | DocumentOp::UpdateFromJoin {
            target_collection,
            source_rows: None,
            ..
        }
        | DocumentOp::Merge {
            target_collection,
            resolved_inserts: None,
            ..
        } => target_collection.as_str(),
        DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => return false,
    };
    crate::control::planner::materialized_sum::drives_cross_shard_sum(
        state,
        written,
        task.tenant_id,
        task.database_id,
    )
    .unwrap_or(true)
}

/// Whether `task` is a `MERGE` into an edge-bearing collection. A catalog
/// read error reads as edge-bearing, so the MERGE takes the transaction
/// that keeps its edges consistent. A target name without its database's
/// form is an error.
fn merges_into_edge_bearing(state: &SharedState, task: &PhysicalTask) -> crate::Result<bool> {
    let PhysicalPlan::Document(DocumentOp::Merge {
        target_collection, ..
    }) = &task.plan
    else {
        return Ok(false);
    };
    let bare =
        nodedb_types::CollectionKey::from_qualified(task.database_id, target_collection)?.name();
    Ok(state
        .credentials
        .catalog()
        .get_collection(task.database_id, task.tenant_id.as_u64(), bare)
        .map_or(true, |coll| {
            coll.is_some_and(|coll| coll.has_implicit_edges)
        }))
}

/// The error for a statement that fires a joined body but plans a write its
/// implicit transaction cannot hold: that write will apply at once and
/// survive the transaction's rollback.
pub fn unbufferable_joined_statement() -> crate::Error {
    crate::Error::BadRequest {
        detail: "this statement fires a BEFORE, INSTEAD OF or SYNC AFTER trigger, so it runs \
                 in one transaction with the trigger bodies, and it plans a write a \
                 transaction cannot hold. Write the rows with statements a transaction can \
                 stage, such as point writes by primary key."
            .into(),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::RowSource;
    use nodedb_physical::physical_task::PostSetOp;
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::types::VShardId;
    use crate::wal::WalManager;

    fn shared_state(dir: &tempfile::TempDir) -> std::sync::Arc<SharedState> {
        let wal = std::sync::Arc::new(
            WalManager::open_for_testing(&dir.path().join("joined.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        SharedState::new(dispatcher, wal).expect("state")
    }

    fn task(plan: PhysicalPlan) -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: DatabaseId::DEFAULT,
            plan,
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    #[test]
    fn autocommit_insert_select_needs_implicit_txn() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = shared_state(&dir);
        let insert_select = task(PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
            source: RowSource::whole_collection(QualifiedCollection::new(
                DatabaseId::DEFAULT,
                "src",
            )),
            returning: None,
            rls_filters: Vec::new(),
        }));
        assert!(statement_needs_implicit_txn(&state, &[insert_select]).expect("classify"));
    }

    #[test]
    fn plain_point_insert_without_triggers_or_sums_stays_direct() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = shared_state(&dir);
        let point = task(PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
            document_id: "k1".into(),
            value: Vec::new(),
            if_absent: false,
            surrogate: Surrogate::new(1),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }));
        assert!(!statement_needs_implicit_txn(&state, &[point]).expect("classify"));
    }
}
