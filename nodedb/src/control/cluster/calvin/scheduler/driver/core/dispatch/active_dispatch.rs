// SPDX-License-Identifier: BUSL-1.1

//! Active (dependent-read) transaction dispatch on the data-group leader:
//! submits a `CalvinExecuteActive` task once all passive results have landed.

use std::time::Instant;

use nodedb_cluster::calvin::types::SequencedTxn;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;

use super::super::deferred::{DispatchOutcome, DispatchStep};
use super::super::scheduler::Scheduler;
use super::primary_write::{
    plans_have_primary_write, plans_have_returning, plans_raise_write_mark,
    txn_has_non_derived_write,
};
use super::static_dispatch::IndexedPlans;
use crate::control::cluster::calvin::scheduler::driver::staged_returning::StagedReturning;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;

impl Scheduler {
    /// Dispatch an active dependent-read txn once all passive results are in.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn dispatch_active_txn(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        injected_reads: std::collections::BTreeMap<
            nodedb_physical::physical_plan::meta::PassiveReadKeyId,
            nodedb_types::Value,
        >,
    ) {
        if txn.tx_class.multi_part.is_some() {
            self.dispatch_multi_part_active(txn, txn_id, lock_owner);
            return;
        }
        let request_id = self.next_request_id();
        let tenant_id = txn.tx_class.tenant_id;
        let epoch = txn.epoch;
        let position = txn.position;

        let plans = match super::super::super::helpers::decode_plans(txn.plans()) {
            Ok(p) => p,
            Err(e) => {
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
        };
        // An assembled multi-part txn carries only its local tasks. The
        // whole-transaction fact comes from its manifest.
        let has_non_derived_write = match &txn.tx_class.multi_part {
            Some(manifest) => manifest.user_write,
            None => txn_has_non_derived_write(&plans),
        };
        let IndexedPlans {
            mut plans,
            indexes: plan_indexes,
        } = match self.local_calvin_slice(plans, txn.tx_class.database_id, epoch, position) {
            Ok(p) if !p.plans.is_empty() => p,
            Ok(_) => {
                // Only a vShard the write set names opens a barrier, so an
                // active txn dispatched here carries a local write slice. An
                // empty local slice means the plans and the write set
                // disagree, so it rejects the plans rather than dispatching
                // an active task with nothing to apply.
                let e = crate::Error::Internal {
                    detail: format!(
                        "calvin active txn {epoch}/{position} homes no local write plans \
                         for vshard {}",
                        self.vshard_id
                    ),
                };
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
            Err(e) => {
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
        };
        let Some(identities) =
            self.bind_local_identities(&mut plans, txn.tx_class.database_id, tenant_id, txn_id)
        else {
            return;
        };
        // A write slice of an unpinned class is malformed on every replica.
        let pins = match super::slice_pins::slice_pins(&txn.tx_class, &plans) {
            Ok(pins) => pins,
            Err(e) => {
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
        };
        let has_primary_write = plans_have_primary_write(&plans, has_non_derived_write);
        let raises_write_mark = plans_raise_write_mark(&plans, has_primary_write);
        let has_returning = plans_have_returning(&plans);
        let mut scope = super::super::super::types::SliceScope::of_plans(&plans);
        scope.identities = identities;
        scope.pins = pins;
        let plan = PhysicalPlan::Meta(MetaOp::CalvinExecuteActive {
            epoch,
            position,
            tenant_id,
            plans,
            injected_reads,
            epoch_system_ms: txn.epoch_system_ms,
            // The participant validates its slice of the read set at the
            // transaction's snapshot, as a static stage does.
            versioned_reads: txn.tx_class.versioned_reads.as_slice().to_vec(),
            snapshot_ordinal: txn.tx_class.snapshot_ordinal,
        });

        // A stage writes no WAL record, so no committed LSN rides on it.
        let database_id = txn.tx_class.database_id;
        // The stage carries the slice's pins.
        let config_pins = scope.request_pins();
        let mut request =
            self.build_exempt_request(request_id, tenant_id, database_id, plan, config_pins);
        // The stage judges a role-guarded transition against the writer's roles.
        request.user_roles = txn.tx_class.user_roles.clone();

        // The txn enters `pending` before the dispatch, so a stage refused at
        // capacity stays in flight with its locks until the re-send.
        // The leader checks the transaction's collection incarnations.
        let (superseded, gates) = self.check_incarnations(&txn.tx_class);
        let transcripts = self.returning_evals.transcripts_for(txn_id, &txn);
        let returning = StagedReturning::of_txn_slice(&txn, plan_indexes, transcripts);
        self.pending.insert(
            txn_id,
            super::super::super::types::PendingTxn {
                txn,
                lock_owner,
                // no-determinism: dispatch_time is scheduler observability, not Calvin WAL data
                dispatch_time: Instant::now(),
                has_primary_write,
                raises_write_mark,
                has_returning,
                // The dependent-read active path STAGES (OLLP verify +
                // buffer, no base apply); its response drives the same
                // resolve and redo proposal as the static path.
                // `resolve_staged_commit` reads the `stage_vote` the active
                // handler sets.
                commit_state: super::super::super::types::CommitState::Staged,
                // The dispatch below records its request.
                awaiting: None,
                // Set only once the txn parks in `AwaitingVerdict`.
                verdict_deadline: None,
                stage_error: None,
                scope,
                // Set once a committed slice resolves its redo.
                redo: None,
                superseded,
                gates,
                ungated: false,
                returning,
            },
        );

        if let DispatchOutcome::Failed(error) =
            self.dispatch_sequenced(txn_id, DispatchStep::StageActive, request)
        {
            self.fail_dispatch_step(txn_id, DispatchStep::StageActive, error);
        }
    }
}

#[cfg(test)]
#[path = "active_dispatch_tests.rs"]
mod tests;
