// SPDX-License-Identifier: BUSL-1.1

//! Dependent-read barrier entries and the barrier's decision.
//!
//! The data-group apply loop folds every `CalvinReadResult` and
//! `CalvinReadTimeout` entry into the txn's stored barrier row and this
//! vShard's read-result buffer. The scheduler takes a txn's entries into its
//! `barrier_logs` once it holds the txn: at the grant, and on each push for a
//! txn it holds. A txn the buffer holds as stored reads its row. A barrier then
//! decides from the log alone (see
//! [`crate::control::cluster::calvin::scheduler::BarrierLog`]), so every
//! replica that leads the vShard decides it alike:
//!
//! - complete: the leader checks the values against the ones the coordinator
//!   read, and stages the active slice or votes `PredictionDrift`;
//! - refused: a passive vShard's read failed, so the leader votes abort at
//!   once. Its vote carries no refusal: the passive vShard's own vote
//!   carries the read's error, and the verdict reports it;
//! - timed out: the leader votes abort;
//! - waiting: the barrier stays open, unless an abort verdict is stored.
//!
//! The same log carries the `RETURNING` sequence changes of the plans a
//! local plan follows (see `returning_eval::rounds`). A staged txn whose
//! evaluation waits for them takes its next step on each drain.
//!
//! A follower keeps the log of each dependent txn it holds. A promotion
//! opens the barrier from it and reaches the decision the earlier leader
//! reached.

use std::sync::Arc;

use tracing::{error, info, warn};

use nodedb_cluster::calvin::AbortReason;

use super::super::barrier::{PendingDependentBarrier, expected_reads_drift};
use super::scheduler::Scheduler;
use crate::control::cluster::calvin::scheduler::barrier_store;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::control::cluster::calvin::scheduler::{BarrierLog, BarrierOutcome, BufferedEvents};

impl Scheduler {
    /// Take the buffered barrier entries of every dependent txn this
    /// scheduler holds, and decide each open barrier they reach.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn drain_read_results(
        &mut self,
    ) {
        let buffer = Arc::clone(&self.read_results);
        let taken = buffer.take_held(|txn_id| self.holds_barrier_txn(txn_id));
        for (txn_id, events) in taken {
            if self.absorb(txn_id, events) {
                self.decide_barrier(txn_id);
                self.advance_returning(txn_id);
            }
        }
    }

    /// Take the buffered barrier entries of `txn_id`, which this scheduler
    /// holds from now on.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn absorb_buffered_reads(
        &mut self,
        txn_id: TxnId,
    ) {
        if let Some(events) = self.read_results.take(txn_id) {
            self.absorb(txn_id, events);
        }
    }

    /// Fold `events` of `txn_id` into its barrier log. A stored txn's
    /// events are its row's, extended with the ones memory held. Returns
    /// whether the log took them.
    ///
    /// A row this node cannot read goes back to the buffer, still stored:
    /// the barrier stays open, and the next pass reads the row again.
    fn absorb(&mut self, txn_id: TxnId, events: BufferedEvents) -> bool {
        let mut log = if events.stored {
            match barrier_store::load_log(self.shared.credentials.catalog(), self.vshard_id, txn_id)
            {
                Ok(stored) => stored,
                Err(e) => {
                    error!(
                        vshard_id = self.vshard_id,
                        epoch = txn_id.epoch,
                        position = txn_id.position,
                        error = %e,
                        "calvin: the barrier row of a held txn does not load; reading it again \
                         on the next pass"
                    );
                    crate::diag::calvin_barrier_log_store_failed(
                        Some(self.vshard_id),
                        Some((txn_id.epoch, txn_id.position)),
                        "load",
                        &e,
                    );
                    self.read_results.restore(txn_id, events);
                    return false;
                }
            }
        } else {
            BarrierLog::default()
        };
        log.extend(events.memory);
        self.barrier_logs.entry(txn_id).or_default().extend(log);
        true
    }

    /// Whether `txn_id` is a txn with barrier entries this scheduler
    /// holds: at a barrier, or in `pending` as a dependent-read txn or one
    /// whose `RETURNING` plans follow other plans' sequence changes.
    fn holds_barrier_txn(&self, txn_id: TxnId) -> bool {
        self.dependent_barrier.contains_key(&txn_id)
            || self.pending.get(&txn_id).is_some_and(|pending| {
                let tx_class = &pending.txn.tx_class;
                tx_class.dependent_reads.is_some()
                    || tx_class
                        .returning
                        .as_ref()
                        .is_some_and(|contract| contract.orders_sequences())
            })
    }

    /// Open `barrier` for `txn_id` and decide it from the entries the log
    /// holds already.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn open_barrier(
        &mut self,
        txn_id: TxnId,
        barrier: PendingDependentBarrier,
    ) {
        self.dependent_barrier.insert(txn_id, barrier);
        self.absorb_buffered_reads(txn_id);
        self.decide_barrier(txn_id);
    }

    /// Decide the open barrier of `txn_id` from its log.
    fn decide_barrier(&mut self, txn_id: TxnId) {
        let Some(barrier) = self.dependent_barrier.get(&txn_id) else {
            return;
        };
        let empty = BarrierLog::default();
        let log = self.barrier_logs.get(&txn_id).unwrap_or(&empty);
        match log.outcome(&barrier.passive) {
            BarrierOutcome::Complete => self.complete_barrier(txn_id),
            BarrierOutcome::Refused => {
                info!(
                    vshard_id = self.vshard_id,
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    "calvin: a passive read failed; voting abort"
                );
                self.abort_open_barrier(
                    txn_id,
                    AbortReason::ParticipantError,
                    "a passive vShard's dependent read failed".to_owned(),
                );
            }
            BarrierOutcome::TimedOut => {
                let missing = log.missing(&barrier.passive);
                warn!(
                    vshard_id = self.vshard_id,
                    epoch = txn_id.epoch,
                    position = txn_id.position,
                    ?missing,
                    "calvin: the log timed out the dependent-read barrier; voting abort"
                );
                self.metrics.record_executor_error();
                self.metrics.record_infra_abort(
                    crate::control::cluster::calvin::scheduler::metrics::infra_abort_reason::PASSIVE_PARTICIPANT_TIMEOUT,
                );
                self.abort_open_barrier(
                    txn_id,
                    AbortReason::ParticipantError,
                    format!(
                        "the dependent-read barrier timed out in the log before the read \
                         results of passive vShards {missing:?}"
                    ),
                );
            }
            BarrierOutcome::Waiting => {
                // An abort verdict is stored already: a peer voted abort. The
                // txn stages nothing here, so its locks free at once.
                let verdict = self.registry.verdict(nodedb_cluster::calvin::TxnId::new(
                    txn_id.epoch,
                    txn_id.position,
                ));
                if verdict == Some(false) {
                    self.abort_open_barrier(
                        txn_id,
                        AbortReason::ParticipantError,
                        "an abort verdict reached the txn's open dependent-read barrier".to_owned(),
                    );
                }
            }
        }
    }

    /// Close the complete barrier of `txn_id`: stage the active slice with
    /// the read values, or vote `PredictionDrift` when a value differs from
    /// the one the coordinator read.
    fn complete_barrier(&mut self, txn_id: TxnId) {
        let Some(barrier) = self.dependent_barrier.remove(&txn_id) else {
            return;
        };
        let injected = self
            .barrier_logs
            .get(&txn_id)
            .map(BarrierLog::injected_reads)
            .unwrap_or_default();
        let drift = barrier
            .txn
            .tx_class
            .dependent_reads
            .as_ref()
            .and_then(|spec| expected_reads_drift(spec, &injected));
        if let Some(detail) = drift {
            info!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                %detail,
                "calvin: a passive read moved since the coordinator read it; voting prediction drift"
            );
            self.park_unstaged(
                barrier.txn,
                txn_id,
                barrier.lock_owner,
                AbortReason::PredictionDrift,
                detail,
            );
            return;
        }
        self.dispatch_active_txn(barrier.txn, txn_id, barrier.lock_owner, injected);
    }

    /// Close the open barrier of `txn_id` with an abort vote for `reason`.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn abort_open_barrier(
        &mut self,
        txn_id: TxnId,
        reason: AbortReason,
        detail: String,
    ) {
        let Some(barrier) = self.dependent_barrier.remove(&txn_id) else {
            return;
        };
        self.park_unstaged(barrier.txn, txn_id, barrier.lock_owner, reason, detail);
    }

    /// Hand the barrier log of every txn this scheduler did not finish back
    /// to the vShard's read-result buffer. A stopping scheduler calls it, so
    /// the next scheduler of the vShard starts from the same entries.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn return_barrier_logs(
        &mut self,
    ) {
        for (txn_id, log) in std::mem::take(&mut self.barrier_logs) {
            if !self.ledger.is_applied(txn_id.epoch, txn_id.position) {
                self.read_results.restore(
                    txn_id,
                    BufferedEvents {
                        memory: log,
                        stored: false,
                    },
                );
            }
        }
    }

    /// Remove every stored barrier row of this vShard whose txn finished.
    /// A failed pass keeps the rows, and the next stall tick retries.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn sweep_finished_barrier_rows(
        &self,
    ) {
        if let Err(e) = barrier_store::sweep_finished(
            self.shared.credentials.catalog(),
            self.vshard_id,
            &self.ledger,
        ) {
            warn!(
                vshard_id = self.vshard_id,
                error = %e,
                "calvin: the barrier rows of finished txns were not removed; retrying on \
                 the next stall tick"
            );
            crate::diag::calvin_barrier_log_store_failed(Some(self.vshard_id), None, "remove", &e);
        }
    }

    /// Drop every barrier entry of `txn_id`, which finished here: the
    /// buffered ones, and its stored row.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn forget_barrier_entries(
        &mut self,
        txn_id: TxnId,
        held_log: bool,
    ) {
        let buffered = self.read_results.forget_txn(txn_id);
        if !held_log && !buffered {
            return;
        }
        // A failed remove leaves the row of a finished txn. No barrier reads
        // it, and the stall tick's sweep removes it.
        if let Err(e) =
            barrier_store::remove_log(self.shared.credentials.catalog(), self.vshard_id, txn_id)
        {
            warn!(
                vshard_id = self.vshard_id,
                epoch = txn_id.epoch,
                position = txn_id.position,
                error = %e,
                "calvin: the barrier row of a finished txn was not removed"
            );
            crate::diag::calvin_barrier_log_store_failed(
                Some(self.vshard_id),
                Some((txn_id.epoch, txn_id.position)),
                "remove",
                &e,
            );
        }
    }
}

#[cfg(test)]
#[path = "read_result_tests.rs"]
mod tests;
