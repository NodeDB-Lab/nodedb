// SPDX-License-Identifier: BUSL-1.1

//! Streamed validation and metadata extraction over a multi-part transaction's
//! [`PartReader`].
//!
//! Validates every part and chunk in index order while keeping at most one
//! decoded part batch in RAM at any instant. Never materializes the full
//! transaction's `Vec<PhysicalPlan>` or a `LocalPlans` buffer.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use nodedb_cluster::calvin::types::SequencedTxn;
use nodedb_physical::physical_plan::{RedoOrigin, RedoSumTargets, written_collections};

use super::dispatch::primary_write::{
    plans_have_primary_write, plans_have_returning, plans_raise_write_mark,
};
use super::dispatch::slice_pins::PinAccumulator;
use super::parts_error::PartsError;
use super::parts_spill::{PartReader, ReceivedPart};
use crate::control::cluster::calvin::scheduler::driver::types::{
    SliceScope, reads_whole_collection_at_resolve,
};
use crate::control::planner::calvin::incarnation_names::{NamedIncarnation, incarnation_names};
use crate::control::wal_replication::transaction_redo::sum_targets::extend_redo_sum_targets;

/// Streamed per-slice metadata computed in O(1 part) RAM across all parts of a
/// multi-part Calvin transaction.
#[derive(Debug, Clone)]
pub(super) struct StreamedSliceMeta {
    pub local_task_count: u32,
    pub has_primary_write: bool,
    pub raises_write_mark: bool,
    pub has_returning: bool,
    pub returning_indexes: BTreeMap<u32, u32>,
    pub scope: SliceScope,
}

/// Validate all received parts of `txn` in index order and compute its slice
/// scope, write flags, sparse `RETURNING` mapping, and filtered config pins.
pub(super) fn validate_and_scope_parts(
    txn: &SequencedTxn,
    received: &BTreeMap<u32, ReceivedPart>,
    spill_path: Option<&Path>,
    spill_error: Option<&str>,
    database_id: crate::types::DatabaseId,
    vshard_id: u32,
) -> Result<StreamedSliceMeta, PartsError> {
    if let Some(detail) = spill_error {
        return Err(PartsError::SpillFailed {
            detail: detail.to_owned(),
        });
    }
    let manifest = &txn.tx_class.multi_part;
    let txn_has_non_derived_write = manifest.as_ref().is_some_and(|m| m.user_write);
    let client_wrote = manifest.as_ref().is_none_or(|m| m.client_write);
    let class_body = txn.body_plans();
    let contract = txn.tx_class.returning.as_ref();

    let mut reader = PartReader::new(received, spill_path, database_id, vshard_id, None);
    let mut local_task_count: u32 = 0;
    let mut local_body_count: u32 = 0;
    let mut has_primary_write = false;
    let mut raises_write_mark = false;
    let mut has_returning = false;
    let mut returning_indexes = BTreeMap::new();
    let mut collections = BTreeSet::new();
    let mut named_incarnations: BTreeSet<NamedIncarnation> = BTreeSet::new();
    let mut sum_by_collection: BTreeMap<String, RedoSumTargets> = BTreeMap::new();
    let mut origin = RedoOrigin::Commit;
    let mut resolve_at_turn = false;
    let mut pin_acc = PinAccumulator::default();

    while let Some(batch) = reader.next_batch()? {
        if batch.tasks.is_empty() {
            continue;
        }
        for (global_task, plan) in batch.tasks {
            let local_idx = local_task_count;
            local_task_count =
                local_task_count
                    .checked_add(1)
                    .ok_or(PartsError::TaskIndexOverflow {
                        part: batch.part_index,
                    })?;

            if class_body.binary_search(&global_task).is_ok() {
                local_body_count = local_body_count.saturating_add(1);
            }
            let one = std::slice::from_ref(&plan);
            let plan_primary = plans_have_primary_write(one, txn_has_non_derived_write);
            has_primary_write |= plan_primary;
            raises_write_mark |= plans_raise_write_mark(one, plan_primary);
            has_returning |= plans_have_returning(one);

            let in_contract =
                contract.is_some_and(|c| c.plans.iter().any(|cp| cp.plan_index == global_task));
            if in_contract || plan.returning_target().is_some() {
                returning_indexes.insert(local_idx, global_task);
            }

            collections.extend(written_collections(one));
            named_incarnations.extend(incarnation_names(one, |p| {
                written_collections(std::slice::from_ref(p))
            }));
            extend_redo_sum_targets(&mut sum_by_collection, one);
            if RedoOrigin::of_plans(one) == RedoOrigin::Restore {
                origin = RedoOrigin::Restore;
            }
            resolve_at_turn |= reads_whole_collection_at_resolve(&plan);
            pin_acc.observe_batch(one);
        }
    }

    let pins = pin_acc
        .finish(&txn.tx_class)
        .map_err(|e| PartsError::InvalidPins {
            detail: e.to_string(),
        })?;
    let body_only = client_wrote && local_task_count > 0 && local_body_count == local_task_count;
    let scope = SliceScope {
        writes: local_task_count > 0,
        collections: collections.into_iter().collect(),
        incarnation_names: named_incarnations.into_iter().collect(),
        sum_targets: sum_by_collection.into_values().collect(),
        identities: Vec::new(),
        origin,
        body_only,
        resolve_at_turn,
        pins,
    };

    Ok(StreamedSliceMeta {
        local_task_count,
        has_primary_write,
        raises_write_mark,
        has_returning,
        returning_indexes,
        scope,
    })
}
