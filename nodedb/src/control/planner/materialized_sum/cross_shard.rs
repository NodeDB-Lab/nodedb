// SPDX-License-Identifier: BUSL-1.1

//! Append a task of its own for every materialized-sum target that does NOT
//! share its source collection's vShard.
//!
//! Co-resident targets ride the source write's transaction for free;
//! cross-shard ones ship as a separate [`DocumentOp::ApplyBalanceDelta`]
//! task homed on the target's vShard — mirroring the implicit graph edge
//! mechanism, so the pair goes multi-shard via the two tasks' own
//! `vshard_id`s and Calvin commits them together or not at all.
//!
//! Only runs where the plan determines the delta NUMBER by itself:
//! `PointInsert`/`BatchInsert` (new rows, whole value credited, no
//! pre-image to subtract). Every other shape's delta needs an image the
//! plan doesn't carry, so it keeps folding on the Data Plane instead.
//! `if_absent` inserts are excluded: a silently-skipped row owes nothing,
//! and the plan can't know which rows will be skipped.

use rust_decimal::Decimal;

use nodedb_physical::physical_plan::{
    DocumentOp, PhysicalPlan, ResolvedSumTarget, resolved_sum_surrogate,
};
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::state::SharedState;
use crate::query::sum_target_is_co_resident;
use crate::types::{DatabaseId, TenantId};

/// One balance write this pass decided to ship on its own task.
struct AppendedDelta {
    binding_target: String,
    task: PhysicalTask,
}

/// Append an `ApplyBalanceDelta` task per cross-shard target, and record the
/// deferral on the source op so the Data Plane does not also apply it.
///
/// Runs AFTER [`resolve_materialized_sum_targets`](super::resolve) — it consumes
/// that pass's `resolved_sum_targets`, and issues no lookup of its own. A
/// collection that drives no binding costs one cached index probe and nothing
/// else.
pub fn append_cross_shard_balance_tasks(
    state: &SharedState,
    tasks: &mut Vec<PhysicalTask>,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<()> {
    let schema_version = state.schema_version.current();
    let catalog = state.credentials.catalog();
    let crs = crate::control::crs_context::crs_context_for(state);

    // Collected first so the immutable walk of `tasks` does not borrow-conflict
    // with the `&mut Vec` pushed into below — the same two-phase shape
    // `append_implicit_edge_tasks` uses.
    let mut appended: Vec<(usize, Vec<AppendedDelta>)> = Vec::new();
    for (index, task) in tasks.iter().enumerate() {
        let PhysicalPlan::Document(op) = &task.plan else {
            continue;
        };
        let Some(SettleableInsert {
            collection,
            docs,
            resolved,
        }) = settleable_insert(op)?
        else {
            continue;
        };
        let source = nodedb_types::CollectionKey::from_qualified_str(database_id, collection)?;
        let Some(bindings) = state.materialized_sum_index.bindings_for_source(
            catalog,
            schema_version,
            database_id,
            tenant_id,
            source.name(),
        )?
        else {
            continue;
        };

        let mut for_task = Vec::new();
        for binding in bindings.iter() {
            if sum_target_is_co_resident(source, &binding.target_collection) {
                continue;
            }
            for (join_value, delta) in crate::query::binding_insert_deltas(binding, &docs, &crs)? {
                // A zero net delta leaves the stored total unchanged, so the
                // read-modify-write on the target would rewrite the row
                // byte-for-byte. Shipping a task for it would also make an
                // otherwise single-shard statement multi-shard for nothing.
                if delta == Decimal::ZERO {
                    continue;
                }
                let surrogate =
                    resolved_sum_surrogate(resolved, &binding.target_collection, &join_value)
                        .ok_or_else(|| crate::Error::MaterializedSumTargetNotFound {
                            target_collection: binding.target_collection.clone(),
                            join_column: binding.join_column.clone(),
                            join_value: join_value.clone(),
                        })?;
                for_task.push(AppendedDelta {
                    binding_target: binding.target_collection.clone(),
                    task: super::settle::balance_task(super::settle::BalanceTaskSpec {
                        txn_id: task.txn_id,
                        database_id,
                        tenant_id,
                        binding,
                        surrogate,
                        join_value,
                        delta,
                    }),
                });
            }
        }
        if !for_task.is_empty() {
            appended.push((index, for_task));
        }
    }

    for (index, deltas) in appended {
        for delta in deltas {
            // The deferral is recorded on the SOURCE op before its sibling is
            // pushed, so a plan can never carry the appended task without the
            // instruction that stops the source core applying it too.
            defer_binding(&mut tasks[index].plan, delta.binding_target);
            tasks.push(delta.task);
        }
    }

    Ok(())
}

/// A write whose materialized-sum delta the PLAN already determines: its source
/// collection, the row images it will store, and the resolve pass's join-value →
/// surrogate table.
struct SettleableInsert<'a> {
    collection: &'a str,
    docs: Vec<serde_json::Value>,
    resolved: &'a [ResolvedSumTarget],
}

/// The settleable shape of `op`, or `None` for every other op.
///
/// The match is exhaustive so a new `DocumentOp` variant must state which side
/// it is on: a variant that silently fell through would either lose its
/// cross-shard balance or, worse, have one guessed for it.
fn settleable_insert(op: &DocumentOp) -> crate::Result<Option<SettleableInsert<'_>>> {
    match op {
        DocumentOp::PointInsert {
            collection,
            value,
            if_absent,
            resolved_sum_targets,
            ..
        } => {
            // A skipped conflict inserts nothing and owes its target nothing,
            // and the plan cannot tell which rows will be skipped.
            if *if_absent {
                return Ok(None);
            }
            Ok(Some(SettleableInsert {
                collection: collection.as_str(),
                docs: decode_bodies(std::slice::from_ref(value)),
                resolved: resolved_sum_targets.as_slice(),
            }))
        }
        DocumentOp::BatchInsert {
            collection,
            documents,
            if_absent,
            resolved_sum_targets,
            ..
        } => {
            if *if_absent {
                return Ok(None);
            }
            let bodies: Vec<&[u8]> = documents.iter().map(|(_, v)| v.as_slice()).collect();
            Ok(Some(SettleableInsert {
                collection: collection.as_str(),
                docs: decode_bodies(&bodies),
                resolved: resolved_sum_targets.as_slice(),
            }))
        }
        // Every other write's delta is a difference between two images, at
        // least one of which the plan does not carry — an UPDATE's pre-image,
        // a DELETE's removed row, a `PointPut`/`Upsert`'s stored row when one
        // is already there. They fold on the Data Plane from the real images
        // and their cross-shard targets are not deferred here.
        DocumentOp::PointPut { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        // Reads, index DDL, and the balance task this pass itself appends.
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        // Already resolved: the resolve pass copied the plan's own
        // `resolved_sum_targets` onto every mutation it produced.
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => Ok(None),
    }
}

/// Record that one binding's delta travels on its own task. Exhaustive for the
/// same reason [`settleable_insert`] is.
fn defer_binding(plan: &mut PhysicalPlan, target_collection: String) {
    let PhysicalPlan::Document(op) = plan else {
        return;
    };
    let deferred = match op {
        DocumentOp::PointInsert {
            deferred_sum_targets,
            ..
        }
        | DocumentOp::BatchInsert {
            deferred_sum_targets,
            ..
        } => deferred_sum_targets,
        DocumentOp::PointPut { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        // See `settleable_insert`.
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => return,
    };
    if !deferred.contains(&target_collection) {
        deferred.push(target_collection);
    }
}

/// Decode each MessagePack row body into a document.
///
/// A body that will not decode carries no column any binding can read, so it
/// contributes no delta — the same conclusion the Data-Plane hook reaches for a
/// submitted body it cannot decode.
fn decode_bodies<B: AsRef<[u8]>>(bodies: &[B]) -> Vec<serde_json::Value> {
    bodies
        .iter()
        // A native body reads as the plain body of the same values.
        .filter_map(|body| {
            crate::data::executor::response_codec::decode_body_plain_json(body.as_ref()).ok()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use nodedb_physical::physical_plan::ResolvedSumTarget;
    use nodedb_physical::physical_task::PostSetOp;
    use nodedb_types::Surrogate;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::{MaterializedSumDef, StoredCollection};
    use crate::types::VShardId;
    use crate::wal::WalManager;

    const TENANT: TenantId = TenantId::new(7);
    const DB: DatabaseId = DatabaseId::DEFAULT;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("msum-cs.wal")).expect("open wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        let catalog = state.credentials.catalog();
        let mut target = StoredCollection::stamped_for_test(TENANT.as_u64(), "accounts", "tester");
        target.materialized_sums.push(MaterializedSumDef {
            target_collection: "accounts".to_string(),
            target_column: "balance".to_string(),
            source_collection: "entries".to_string(),
            join_column: "account_id".to_string(),
            value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
        });
        catalog.put_collection(DB, &target).expect("target");
        catalog
            .put_collection(
                DB,
                &StoredCollection::stamped_for_test(TENANT.as_u64(), "entries", "tester"),
            )
            .expect("source");
        state.materialized_sum_index.invalidate();
        (state, dir)
    }

    fn entry_body(account_id: &str, amount: i64) -> Vec<u8> {
        let map = rmpv::Value::Map(vec![
            (
                rmpv::Value::String("account_id".into()),
                rmpv::Value::String(account_id.into()),
            ),
            (
                rmpv::Value::String("amount".into()),
                rmpv::Value::Integer(amount.into()),
            ),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &map).expect("encode body");
        buf
    }

    fn batch_insert_task(if_absent: bool, target_surrogate: Surrogate) -> PhysicalTask {
        PhysicalTask {
            tenant_id: TENANT,
            vshard_id: VShardId::new(0),
            database_id: DB,
            plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
                collection: nodedb_types::QualifiedCollection::new(DB, "entries"),
                documents: vec![
                    ("e1".to_string(), entry_body("acc-1", 25)),
                    ("e2".to_string(), entry_body("acc-1", 15)),
                ],
                if_absent,
                surrogates: vec![Surrogate::new(901), Surrogate::new(902)],
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: vec![ResolvedSumTarget::new(
                    "accounts",
                    "acc-1",
                    target_surrogate,
                )],
                deferred_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_times: vec![Default::default(); 2],
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    #[test]
    fn batch_insert_if_absent_skips_cross_shard_credit() {
        let (state, _dir) = test_state();
        assert_ne!(
            nodedb_types::CollectionKey::from_bare(DB, "entries").vshard(),
            nodedb_types::CollectionKey::from_bare(DB, "accounts").vshard(),
            "entries and accounts must reside on different vShards"
        );

        let target_surrogate = Surrogate::new(500);

        let mut tasks_absent = vec![batch_insert_task(true, target_surrogate)];
        append_cross_shard_balance_tasks(&state, &mut tasks_absent, TENANT, DB)
            .expect("cross shard pass succeeds for if_absent BatchInsert");
        assert_eq!(tasks_absent.len(), 1, "no ApplyBalanceDelta task appended");
        match &tasks_absent[0].plan {
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                deferred_sum_targets,
                ..
            }) => assert!(
                deferred_sum_targets.is_empty(),
                "if_absent BatchInsert must not defer balance folding"
            ),
            other => panic!("unexpected plan: {other:?}"),
        }

        let mut tasks_normal = vec![batch_insert_task(false, target_surrogate)];
        append_cross_shard_balance_tasks(&state, &mut tasks_normal, TENANT, DB)
            .expect("cross shard pass succeeds for normal BatchInsert");
        assert_eq!(tasks_normal.len(), 2, "expected ApplyBalanceDelta task");
        match &tasks_normal[0].plan {
            PhysicalPlan::Document(DocumentOp::BatchInsert {
                deferred_sum_targets,
                ..
            }) => assert_eq!(deferred_sum_targets, &vec!["accounts".to_string()]),
            other => panic!("unexpected plan: {other:?}"),
        }
        assert!(matches!(
            &tasks_normal[1].plan,
            PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { delta, .. }) if delta == "40"
        ));
    }
}
