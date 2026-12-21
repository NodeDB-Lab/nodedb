// SPDX-License-Identifier: BUSL-1.1

//! The `RETURNING` state a staged Calvin slice holds on its participant
//! leader: the stage's images and the frozen replies, keyed by plan index,
//! and the txn's sequence transcripts.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

use nodedb_cluster::calvin::types::SequencedTxn;

use super::returning_transcripts::TxnTranscripts;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::shared::returning::precommit::{
    FrozenReturningReply, PreparedReturningRow, PreparedRowIdentity,
};
use crate::control::wal_replication::types::FrozenRejection;
use crate::data::executor::response_codec::{StagedPlanImages, StagedReturningImages};

/// Sparse returning index mapping retained for multi-part transactions so
/// non-RETURNING plans consume zero bytes of index tracking in RAM.
#[derive(Debug, Clone, Default)]
pub(super) struct SparseReturningIndexes {
    pub slice_to_global: BTreeMap<u32, u32>,
    pub global_set: BTreeSet<u32>,
}

/// The `RETURNING` state of one staged slice.
#[derive(Debug, Default)]
pub(super) struct StagedReturning {
    /// The index in the class's plan batch of each plan in this vShard's
    /// local slice, in slice order. Empty when no plan carries `RETURNING`.
    pub plan_indexes: Vec<u32>,
    /// Sparse map used by multi-part transactions (`Some` even when empty).
    pub sparse_indexes: Option<SparseReturningIndexes>,
    /// The prepared rows of every local `RETURNING` plan, keyed by its index
    /// in the class's plan batch. Each plan keeps its own rows.
    pub images: BTreeMap<u32, Vec<PreparedReturningRow>>,
    /// The lines each local timeseries ingest plan rejected, keyed by its
    /// index in the class's plan batch. A plan that rejected none has no
    /// entry. Its frozen reply reports them.
    pub rejections: BTreeMap<u32, FrozenRejection>,
    /// Why the slice's images cannot be read: a local plan with no index in
    /// the class's plans, or a stage answer that does not decode. The vote
    /// is an abort.
    pub failed: Option<String>,
    /// The sequence results of every evaluation of the txn's `RETURNING`
    /// lists, shared with every later stage of the txn on this leader.
    pub transcripts: Arc<TxnTranscripts>,
    /// The evaluation in flight, by its sequence number. The vote waits
    /// for it.
    pub evaluating: Option<u64>,
    /// The rows of the images an evaluation took. `images` is empty after
    /// that, so [`Self::row_count`] reads this too.
    pub taken_rows: usize,
    /// The frozen reply of each plan of the round in flight, keyed by its
    /// index in the class's plan batch. Only the leader that evaluated
    /// holds it: every replica reads the stored entry instead.
    pub frozen: BTreeMap<u32, FrozenReturningReply>,
    /// The `CalvinFrozenReply` entry this leader proposed for the round in
    /// flight. The next round, or the commit vote, waits until the stored
    /// reply holds the round's plans.
    pub frozen_entry: Option<OwedFrozenEntry>,
    /// Whether the `RETURNING` evaluation holds the slice's commit vote:
    /// it casts the vote once every local plan is stored.
    pub holds_vote: bool,
    /// When this leader proposes the barrier's timeout entry while a local
    /// plan waits for another participant's sequence changes. `None` while
    /// no plan waits.
    pub wait_due: Option<Instant>,
    /// The local plans whose sequence changes this leader sent to every
    /// participant that follows them.
    pub sent: BTreeSet<u32>,
}

/// A frozen-reply entry, kept while the vote waits for its apply.
#[derive(Debug, Clone)]
pub(super) struct OwedFrozenEntry {
    /// The encoded `ReplicatedEntry`.
    pub bytes: Vec<u8>,
    /// The `(group_id, log_index)` of the last proposal, `None` while no
    /// proposal is in the log.
    pub proposed: Option<(u64, u64)>,
    /// The plans the stored reply held when the entry was built. The entry
    /// carries them unchanged.
    pub base: BTreeSet<u32>,
    /// The plans the entry adds to them: the round's.
    pub round: BTreeSet<u32>,
}

impl StagedReturning {
    /// The state of a slice whose local plans sit at `plan_indexes` in the
    /// class's plan batch.
    pub(super) fn of_slice(plan_indexes: Vec<u32>) -> Self {
        Self {
            plan_indexes,
            ..Self::default()
        }
    }

    /// The state of `txn`'s slice whose local plans sit at `local` in
    /// `txn.plans()`. An assembled multi-part txn runs only its local
    /// tasks, so each index maps to its task's index in the whole txn,
    /// which the contract names. An index with no task fails the slice.
    pub(super) fn of_txn_slice(
        txn: &SequencedTxn,
        local: Vec<u32>,
        transcripts: Arc<TxnTranscripts>,
    ) -> Self {
        let mapped: Option<Vec<u32>> = local.iter().map(|at| txn.task_index(*at)).collect();
        let mut returning = match mapped {
            Some(indexes) => Self::of_slice(indexes),
            None => Self {
                failed: Some(format!(
                    "local plans {local:?} name no task of the txn's {} assembled tasks",
                    txn.local_plans
                        .as_ref()
                        .map_or(0, |plans| plans.task_indexes.len())
                )),
                ..Self::default()
            },
        };
        returning.transcripts = transcripts;
        returning
    }

    /// Multi-part constructor holding ONLY `RETURNING` / contract plan
    /// mappings (`local_slice_index -> global_task_index`).
    pub(super) fn of_multi_part(
        slice_to_global: BTreeMap<u32, u32>,
        transcripts: Arc<TxnTranscripts>,
    ) -> Self {
        let global_set = slice_to_global.values().copied().collect();
        Self {
            sparse_indexes: Some(SparseReturningIndexes {
                slice_to_global,
                global_set,
            }),
            transcripts,
            ..Self::default()
        }
    }

    /// Whether global task index `global_index` belongs to this local slice.
    pub(super) fn contains_global(&self, global_index: u32) -> bool {
        match &self.sparse_indexes {
            Some(sparse) => sparse.global_set.contains(&global_index),
            None => self.plan_indexes.contains(&global_index),
        }
    }

    /// Drop everything a stage and its evaluation left, and keep the plan
    /// indexes and the transcripts. A leader that hands the txn back to
    /// following holds no images, no frozen reply and no evaluation in
    /// flight, so a later stage starts clean.
    pub(super) fn reset_stage(&mut self) {
        self.images.clear();
        self.rejections.clear();
        self.failed = None;
        self.evaluating = None;
        self.taken_rows = 0;
        self.frozen.clear();
        self.frozen_entry = None;
        self.holds_vote = false;
        self.wait_due = None;
        self.sent.clear();
    }

    /// The rows every plan holds.
    #[cfg(test)]
    pub(super) fn row_count(&self) -> usize {
        self.taken_rows + self.images.values().map(Vec::len).sum::<usize>()
    }

    /// Take the images a stage answered with. A stage answers once, so any
    /// earlier images are replaced.
    pub(super) fn absorb(&mut self, staged: StagedReturningImages) -> Result<(), String> {
        let mut images = BTreeMap::new();
        let mut rejections = BTreeMap::new();
        for plan in staged.plans {
            let index = self.class_index(plan.plan)?;
            if plan.rejected > 0 {
                rejections.insert(
                    index,
                    FrozenRejection {
                        collection: plan.collection.clone(),
                        lines: plan.rejected,
                    },
                );
            }
            let rows = prepared_rows(index, plan)?;
            if images.insert(index, rows).is_some() {
                return Err(format!("the stage answered plan {index} twice"));
            }
        }
        self.images = images;
        self.rejections = rejections;
        self.taken_rows = 0;
        Ok(())
    }

    /// The class plan index of the plan at `slice` in the local slice.
    fn class_index(&self, slice: u32) -> Result<u32, String> {
        if let Some(sparse) = &self.sparse_indexes {
            return sparse.slice_to_global.get(&slice).copied().ok_or_else(|| {
                format!(
                    "the stage answered images for local plan {slice}, which has no sparse \
                     RETURNING mapping"
                )
            });
        }
        usize::try_from(slice)
            .ok()
            .and_then(|slice| self.plan_indexes.get(slice))
            .copied()
            .ok_or_else(|| {
                format!(
                    "the stage answered images for local plan {slice} of a slice of {} \
                     indexed plans",
                    self.plan_indexes.len()
                )
            })
    }
}

/// The prepared rows of the plan at class index `index`. Each identity's
/// operation index is `index << 32 | ordinal`.
fn prepared_rows(index: u32, plan: StagedPlanImages) -> Result<Vec<PreparedReturningRow>, String> {
    let StagedPlanImages {
        collection, rows, ..
    } = plan;
    rows.into_iter()
        .map(|row| {
            let fields: ShapedRow = match row.fields {
                nodedb_types::Value::Object(fields) => fields.into_iter().collect(),
                other => {
                    return Err(format!(
                        "row {} of plan {index} is not an object: {other:?}",
                        row.ordinal
                    ));
                }
            };
            Ok(PreparedReturningRow {
                identity: PreparedRowIdentity {
                    collection: collection.clone(),
                    stable_row_key: row.key,
                    operation_index: (u64::from(index) << 32) | u64::from(row.ordinal),
                },
                fields,
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "staged_returning_tests.rs"]
mod tests;
