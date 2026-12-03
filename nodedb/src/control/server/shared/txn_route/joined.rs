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

use super::row_triggers::has_check_constraints;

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
/// transaction. It does in five cases:
///
/// - It holds a predicate write that follows another write. A request of
///   several statements plans as one task set, and each later statement must
///   read the rows the earlier ones wrote, which only the block's staging scan
///   does.
/// - It holds a point UPDATE of a collection with CHECK constraints that an
///   earlier write of the request writes. Its CHECK then reads the row that
///   write left, which only the transaction holds.
/// - It fires a joined body.
/// - It is an `INSERT ... SELECT`, `MERGE`, or `UPDATE ... FROM`, whose writes
///   stage into an implicit transaction and commit or roll back atomically.
/// - An orchestrated write's `RETURNING` list can fail.
pub fn statement_needs_implicit_txn(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<bool> {
    Ok(holds_ordered_predicate_write(tasks)
        || tasks.iter().any(|task| {
            matches!(
                &task.plan,
                PhysicalPlan::Document(
                    DocumentOp::InsertSelect { .. }
                        | DocumentOp::Merge { .. }
                        | DocumentOp::UpdateFromJoin { .. }
                )
            )
        })
        || statement_fires_joined_body(state, tasks)
        || orchestrated_returning_can_fail(state, tasks)
        || updates_checked_row_after_write(state, tasks)?)
}

/// Whether a point UPDATE of `tasks` writes a collection with CHECK
/// constraints that an earlier write of `tasks` also writes.
fn updates_checked_row_after_write(
    state: &SharedState,
    tasks: &[PhysicalTask],
) -> crate::Result<bool> {
    let mut written: Vec<String> = Vec::new();
    for task in tasks {
        let Some(info) = classify_dml_write(&task.plan) else {
            continue;
        };
        let point_update = matches!(
            task.plan,
            PhysicalPlan::Document(DocumentOp::PointUpdate { .. })
        );
        if point_update
            && written.contains(&info.collection)
            && has_check_constraints(state, task.database_id, task.tenant_id, &info.collection)?
        {
            return Ok(true);
        }
        written.push(info.collection);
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
    fn autocommit_merge_and_update_from_need_implicit_txn() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = shared_state(&dir);
        let dst = QualifiedCollection::new(DatabaseId::DEFAULT, "dst");
        let src = RowSource::whole_collection(QualifiedCollection::new(DatabaseId::DEFAULT, "src"));
        let merge = task(PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: dst.clone(),
            source: src.clone(),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            clauses: Vec::new(),
            returning: None,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        }));
        let update_from = task(PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
            target_collection: dst,
            source: src,
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            updates: Vec::new(),
            target_filters: Vec::new(),
            returning: None,
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        }));
        assert!(statement_needs_implicit_txn(&state, &[merge]).expect("merge"));
        assert!(statement_needs_implicit_txn(&state, &[update_from]).expect("update_from"));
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
