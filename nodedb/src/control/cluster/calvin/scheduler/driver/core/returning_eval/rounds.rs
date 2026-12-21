// SPDX-License-Identifier: BUSL-1.1

//! The next round of a slice's `RETURNING` evaluation.
//!
//! A slice evaluates its local plans in plan order, in one session. A plan
//! whose contract entry follows another participant's plans waits for
//! their sequence changes, which reach this vShard's barrier log (see
//! [`super::sequence_send`]). A round is the longest run of the slice's
//! unstored plans whose changes are all counted in the log. The leader
//! evaluates the round, stores it with every plan stored before it, sends
//! the round's changes on, and starts the next round. The last round's
//! store casts the commit vote.
//!
//! Every input of a round is in a log: the stored plans in this vShard's
//! frozen-reply row, the other participants' changes in its barrier log. So
//! a new leader that evaluates a round again reads the same inputs.
//!
//! The session takes every change in statement order, `(plan, vShard)`:
//! each stored plan's changes, each counted source's, and each round
//! plan's own as it evaluates.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::super::scheduler::Scheduler;
use super::evaluate::{EvalStep, ReturningJob, ReturningRefusal};
use crate::control::cluster::calvin::scheduler::BarrierLog;
use crate::control::cluster::calvin::scheduler::frozen_replies;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::wal_replication::types::{CalvinFrozenReply, FrozenSequenceEffect};

/// What a slice's commit vote waits for.
pub(super) enum ReturningGate {
    /// Nothing: the slice holds no plan its contract names.
    Open,
    /// Nothing more: the stored reply holds every local plan.
    Stored(CalvinFrozenReply),
    /// The evaluation of the next round.
    Evaluate(Round),
    /// Another participant's sequence changes. `stored` is the stored
    /// reply, whose changes this leader sends on meanwhile.
    Wait { stored: Option<CalvinFrozenReply> },
    /// Nothing more: the slice cannot commit.
    Refuse(ReturningRefusal),
}

/// One round's evaluation and what it builds on.
pub(super) struct Round {
    pub job: ReturningJob,
    /// The stored reply the round follows.
    pub stored: Option<CalvinFrozenReply>,
    /// The plans the round evaluates.
    pub plans: BTreeSet<u32>,
}

impl Scheduler {
    /// What `txn_id`'s commit vote waits for now. Takes the images of the
    /// round it hands out.
    pub(super) fn returning_gate(&mut self, txn_id: TxnId) -> ReturningGate {
        let vshard_id = self.vshard_id;
        // Barrier entries the apply loop buffered before this scheduler
        // held the txn.
        self.absorb_buffered_reads(txn_id);
        let Some(pending) = self.pending.get(&txn_id) else {
            return ReturningGate::Open;
        };
        if let Some(failed) = &pending.returning.failed {
            return ReturningGate::Refuse(ReturningRefusal::internal(failed.clone()));
        }
        let tx_class = Arc::clone(&pending.txn.tx_class);
        let Some(contract) = tx_class.returning.as_ref() else {
            return ReturningGate::Open;
        };
        let local: Vec<u32> = contract
            .plans
            .iter()
            .map(|plan| plan.plan_index)
            .filter(|index| pending.returning.contains_global(*index))
            .collect();
        if local.is_empty() {
            return ReturningGate::Open;
        }
        let stored =
            match frozen_replies::load(self.shared.credentials.catalog(), vshard_id, txn_id) {
                Ok(stored) => stored,
                Err(error) => {
                    crate::diag::calvin_frozen_reply_store_failed(
                        vshard_id,
                        Some((txn_id.epoch, txn_id.position)),
                        "load",
                        &error,
                    );
                    return ReturningGate::Refuse(ReturningRefusal::internal(format!(
                        "calvin RETURNING: the stored frozen reply does not read: {error}"
                    )));
                }
            };
        let held_plans: BTreeMap<u32, Vec<FrozenSequenceEffect>> = stored
            .iter()
            .flat_map(|reply| &reply.plans)
            .map(|plan| (plan.plan_index, plan.sequence_effects.clone()))
            .collect();
        if let Some(stored) = stored
            .as_ref()
            .filter(|_| local.iter().all(|index| held_plans.contains_key(index)))
        {
            return ReturningGate::Stored(stored.clone());
        }

        let empty = BarrierLog::default();
        let log = self.barrier_logs.get(&txn_id).unwrap_or(&empty);
        let mut changes: BTreeMap<(u32, u32), Vec<FrozenSequenceEffect>> = BTreeMap::new();
        let mut seeded: BTreeSet<(u32, u32)> = BTreeSet::new();
        let mut steps = Vec::new();
        let mut round = BTreeSet::new();
        for index in &local {
            let mut missing = false;
            for (plan, source) in contract.sequence_sources(*index, vshard_id) {
                if log.sequence_refused(plan, source) {
                    return ReturningGate::Refuse(ReturningRefusal::follows(format!(
                        "calvin RETURNING: the participant of plan {plan} on vShard {source} \
                         refused before its sequence changes were stored"
                    )));
                }
                match log.sequence_effects(plan, source) {
                    Some(effects) => {
                        changes.insert((plan, source), effects.to_vec());
                    }
                    None => {
                        missing = true;
                        break;
                    }
                }
            }
            if missing {
                break;
            }
            let own = (*index, vshard_id);
            for (key, effects) in changes.range(..own) {
                if seeded.insert(*key) {
                    steps.push(EvalStep::Seed(effects.clone()));
                }
            }
            match held_plans.get(index) {
                Some(effects) => {
                    changes.insert(own, effects.clone());
                }
                None => {
                    steps.push(EvalStep::Plan(*index));
                    round.insert(*index);
                }
            }
        }
        if round.is_empty() {
            return self.wait_or_refuse(txn_id, log.timed_out(), stored);
        }

        let Some(pending) = self.pending.get_mut(&txn_id) else {
            return ReturningGate::Open;
        };
        // A stored plan evaluates no more. A round plan keeps its images
        // until it is stored: another copy can supersede the round, which
        // then evaluates again.
        for index in held_plans.keys() {
            if let Some(rows) = pending.returning.images.remove(index) {
                pending.returning.taken_rows += rows.len();
            }
        }
        let mut plans = BTreeMap::new();
        for index in &round {
            let Some(rows) = pending.returning.images.get(index) else {
                return ReturningGate::Refuse(ReturningRefusal::internal(format!(
                    "calvin RETURNING: the stage answered no images for plan {index}"
                )));
            };
            plans.insert(*index, rows.clone());
        }
        ReturningGate::Evaluate(Round {
            job: ReturningJob {
                shared: Arc::clone(&self.shared),
                tx_class,
                steps,
                plans,
                transcripts: Arc::clone(&pending.returning.transcripts),
            },
            stored,
            plans: round,
        })
    }

    /// The gate of a slice whose next plan waits for another participant's
    /// changes. The log's timeout entry, or an abort verdict, ends the
    /// wait: no change counts after the timeout, and an aborted txn never
    /// commits.
    fn wait_or_refuse(
        &self,
        txn_id: TxnId,
        timed_out: bool,
        stored: Option<CalvinFrozenReply>,
    ) -> ReturningGate {
        if timed_out {
            return ReturningGate::Refuse(ReturningRefusal::follows(
                "calvin RETURNING: the barrier timed out before the sequence changes of an \
                 earlier plan arrived"
                    .to_owned(),
            ));
        }
        let verdict = self.registry.verdict(nodedb_cluster::calvin::TxnId::new(
            txn_id.epoch,
            txn_id.position,
        ));
        if verdict == Some(false) {
            return ReturningGate::Refuse(ReturningRefusal::follows(
                "calvin RETURNING: an abort verdict reached a plan that waits for an earlier \
                 plan's sequence changes"
                    .to_owned(),
            ));
        }
        ReturningGate::Wait { stored }
    }
}

#[cfg(test)]
#[path = "rounds_tests.rs"]
mod tests;
