// SPDX-License-Identifier: BUSL-1.1

//! Static-set ready-transaction dispatch on the data-group leader: local-plan
//! routing and the `CalvinExecuteStatic` submit/stage orchestration.

use std::time::Instant;

use nodedb_cluster::calvin::types::SequencedTxn;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_plan::meta::MetaOp;

use super::super::deferred::{DispatchOutcome, DispatchStep};
use super::super::routing::PlanRouting;
use super::super::scheduler::Scheduler;
use super::primary_write::{
    plans_have_primary_write, plans_have_returning, plans_raise_write_mark,
    txn_has_non_derived_write,
};
use crate::control::cluster::calvin::scheduler::driver::staged_returning::StagedReturning;
use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
use crate::types::DatabaseId;

/// The plans of a transaction that home to this vShard, each beside its
/// index in the transaction's plans.
#[derive(Debug, Default)]
pub(in crate::control::cluster::calvin::scheduler::driver::core) struct IndexedPlans {
    pub plans: Vec<PhysicalPlan>,
    pub indexes: Vec<u32>,
}

/// This vShard's slice of a transaction's write plans, with the indexes into
/// it of the plans a trigger body buffered.
struct LocalSlice {
    plans: Vec<PhysicalPlan>,
    /// The index in the transaction's plans of each of `plans`.
    plan_indexes: Vec<u32>,
    body_plans: Vec<u32>,
    /// Every local plan is a body's, and a client plan homes elsewhere.
    body_only: bool,
    /// The identities the local plans carry, bound in this node's catalog.
    identities: Vec<crate::control::surrogate::CarriedIdentity>,
    /// The class's pins the local plans need, and the CRS pin.
    pins: std::sync::Arc<nodedb_physical::physical_plan::RedoPins>,
}

impl Scheduler {
    /// Filter a transaction's write plans down to the slice that homes to this
    /// scheduler's vShard.
    ///
    /// Returns an EMPTY vector when no write plan homes here — that is NOT an
    /// error: a read-only participant (writes elsewhere, only READS this vShard)
    /// legitimately has no local write slice yet must still validate its reads.
    /// Each caller decides what an empty slice means for its path. A genuinely
    /// malformed plan (control-plane-only, unroutable, or a non-write inside a
    /// write txn) is still a hard `Err`.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn local_calvin_plans(
        &self,
        plans: Vec<PhysicalPlan>,
        database_id: DatabaseId,
        epoch: u64,
        position: u32,
    ) -> crate::Result<Vec<PhysicalPlan>> {
        self.local_calvin_slice(plans, database_id, epoch, position)
            .map(|slice| slice.plans)
    }

    /// [`Self::local_calvin_plans`], with the index in `plans` of each local
    /// plan beside it.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn local_calvin_slice(
        &self,
        plans: Vec<PhysicalPlan>,
        database_id: DatabaseId,
        epoch: u64,
        position: u32,
    ) -> crate::Result<IndexedPlans> {
        let mut local = IndexedPlans::default();
        for (index, plan) in plans.into_iter().enumerate() {
            match super::super::routing::plan_vshard_in_database(&plan, database_id) {
                PlanRouting::Vshards(vshards) => {
                    if vshards.iter().any(|v| v.as_u32() == self.vshard_id) {
                        let index = u32::try_from(index).map_err(|_| crate::Error::Internal {
                            detail: format!(
                                "calvin txn {epoch}/{position} carries more than u32 plans"
                            ),
                        })?;
                        local.plans.push(plan);
                        local.indexes.push(index);
                    }
                }
                PlanRouting::ControlPlaneOnly => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "calvin txn {epoch}/{position} for vshard {} carries a \
                             control-plane-only plan that must never reach the Data \
                             Plane: {}",
                            self.vshard_id,
                            crate::control::planner::computed_row_key::decode_debug_text(&format!(
                                "{plan:?}"
                            ))
                        ),
                    });
                }
                PlanRouting::Unroutable(reason) => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "calvin txn {epoch}/{position} for vshard {} contains an \
                             unroutable plan ({reason}): {}",
                            self.vshard_id,
                            crate::control::planner::computed_row_key::decode_debug_text(&format!(
                                "{plan:?}"
                            ))
                        ),
                    });
                }
                PlanRouting::NotAWrite => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "calvin txn {epoch}/{position} for vshard {} contains a \
                             non-write (read/DDL) plan inside a Calvin write \
                             transaction: {}",
                            self.vshard_id,
                            crate::control::planner::computed_row_key::decode_debug_text(&format!(
                                "{plan:?}"
                            ))
                        ),
                    });
                }
            }
        }

        Ok(local)
    }

    /// Dispatch a static-set ready transaction to the Data Plane executor.
    pub(in crate::control::cluster::calvin::scheduler::driver::core) fn dispatch_txn(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
    ) {
        if txn.tx_class.multi_part.is_some() {
            self.dispatch_multi_part_static(txn, txn_id, lock_owner);
            return;
        }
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
        // whole-transaction facts come from its manifest.
        let has_non_derived_write = match &txn.tx_class.multi_part {
            Some(manifest) => manifest.user_write,
            None => txn_has_non_derived_write(&plans),
        };
        let local_body_plans =
            self.local_body_plans(&plans, txn.tx_class.database_id, txn.body_plans());
        let client_wrote = match &txn.tx_class.multi_part {
            Some(manifest) => manifest.client_write,
            None => (0..plans.len()).any(|index| {
                u32::try_from(index).map_or(true, |index| {
                    txn.body_plans().binary_search(&index).is_err()
                })
            }),
        };
        let IndexedPlans {
            plans: mut local,
            indexes: plan_indexes,
        } = match self.local_calvin_slice(plans, txn.tx_class.database_id, epoch, position) {
            Ok(p) => p,
            Err(e) => {
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
        };
        let Some(identities) =
            self.bind_local_identities(&mut local, txn.tx_class.database_id, tenant_id, txn_id)
        else {
            return;
        };

        // A participant with no local WRITE slice is either a READ-ONLY
        // participant — writes home elsewhere, but a read homes HERE, so it must
        // still validate its slice of the read-set and cast a real commit/abort
        // vote — or a routing bug (neither writes nor reads home here). Only the
        // latter rejects the plans; the former stages a validate-only task below.
        if local.is_empty()
            && !super::super::routing::homes_versioned_read(
                &txn.tx_class.versioned_reads,
                txn.tx_class.database_id,
                self.vshard_id,
            )
        {
            let e = crate::Error::Internal {
                detail: format!(
                    "calvin txn {epoch}/{position} homes no local write plans or reads \
                     for vshard {}",
                    self.vshard_id
                ),
            };
            self.reject_plan(txn, txn_id, lock_owner, &e);
            return;
        }

        // Every replica filters the class's pins to the slice alike. A write
        // slice of an unpinned class is malformed.
        let pins = match super::slice_pins::slice_pins(&txn.tx_class, &local) {
            Ok(pins) => pins,
            Err(e) => {
                self.reject_plan(txn, txn_id, lock_owner, &e);
                return;
            }
        };

        // Write participant (`local` non-empty) or validate-only read
        // participant (`local` empty, a read homes here): both STAGE through the
        // identical static path so each casts a real commit/abort Vote through
        // stage -> resolve -> verdict. The validate-only task stages no plans;
        // its response carries only the read-set vote.
        let body_only = client_wrote && !local.is_empty() && local_body_plans.len() == local.len();
        self.dispatch_calvin_static(
            txn,
            txn_id,
            lock_owner,
            tenant_id,
            LocalSlice {
                plans: local,
                plan_indexes,
                body_plans: local_body_plans,
                body_only,
                identities,
                pins,
            },
            has_non_derived_write,
        );
    }

    /// Indexes into this vShard's local slice of the plans a trigger body
    /// buffered, from their indexes into the transaction's `plans`. Walks the
    /// same homing `local_calvin_plans` does, so the two slices align.
    /// `body_plans` is sorted with no repeats, so membership is a binary search.
    fn local_body_plans(
        &self,
        plans: &[PhysicalPlan],
        database_id: DatabaseId,
        body_plans: &[u32],
    ) -> Vec<u32> {
        if body_plans.is_empty() {
            return Vec::new();
        }
        let mut local_index: u32 = 0;
        let mut local_body = Vec::new();
        for (index, plan) in plans.iter().enumerate() {
            let PlanRouting::Vshards(vshards) =
                super::super::routing::plan_vshard_in_database(plan, database_id)
            else {
                continue;
            };
            if !vshards.iter().any(|v| v.as_u32() == self.vshard_id) {
                continue;
            }
            if u32::try_from(index).is_ok_and(|index| body_plans.binary_search(&index).is_ok()) {
                local_body.push(local_index);
            }
            local_index = local_index.saturating_add(1);
        }
        local_body
    }

    /// Park the txn in `pending` as `Staged`, then build and dispatch its
    /// `CalvinExecuteStatic` task.
    ///
    /// Shared by the write path (`plans` = this vShard's local write slice) and
    /// the validate-only read path (`plans` empty). Both carry the txn's FULL
    /// `versioned_reads` to the apply core, which validates the LOCAL slice of
    /// the read-set — whether or not `plans` is empty — and returns the commit
    /// vote on `stage_vote`. A validate-only task has `has_primary_write ==
    /// false`, so it deposits no result sidecar entry, exactly as intended.
    ///
    /// The txn enters `pending` before the dispatch, so a stage refused at
    /// capacity stays in flight with its locks until the re-send.
    fn dispatch_calvin_static(
        &mut self,
        txn: SequencedTxn,
        txn_id: TxnId,
        lock_owner: TxnId,
        tenant_id: crate::types::TenantId,
        slice: LocalSlice,
        has_non_derived_write: bool,
    ) {
        let LocalSlice {
            plans,
            plan_indexes,
            body_plans,
            body_only,
            identities,
            pins,
        } = slice;
        // The apply-slot identity (used in the CalvinExecuteStatic task and
        // error logs) is exactly `txn_id`; deriving it here keeps the two in
        // lockstep instead of passing the pair redundantly.
        let epoch = txn_id.epoch;
        let position = txn_id.position;
        let request_id = self.next_request_id();
        let has_primary_write = plans_have_primary_write(&plans, has_non_derived_write);
        let raises_write_mark = plans_raise_write_mark(&plans, has_primary_write);
        let has_returning = plans_have_returning(&plans);
        let mut scope = super::super::super::types::SliceScope::of_plans(&plans);
        scope.body_only = body_only;
        scope.identities = identities;
        scope.pins = pins;
        let database_id = txn.tx_class.database_id;
        let plan = PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic {
            epoch,
            position,
            tenant_id,
            plans,
            epoch_system_ms: txn.epoch_system_ms,
            // The replicated read-set travels to the apply core so each
            // participant can check, at apply, whether its slice of the reads was
            // still current. Empty for pure-write / autocommit transactions.
            versioned_reads: txn.tx_class.versioned_reads.as_slice().to_vec(),
            // The snapshot those reads ran at. A read is current while no
            // version of what it observed is newer than this ordinal.
            snapshot_ordinal: txn.tx_class.snapshot_ordinal,
            body_plans,
        });

        // A stage writes no WAL record, so no committed LSN rides on it.
        // The stage carries the slice's pins.
        let config_pins = scope.request_pins();
        let mut request =
            self.build_exempt_request(request_id, tenant_id, database_id, plan, config_pins);
        // The stage tags the rows it stages by the slice's source.
        request.event_source = super::super::request::slice_event_source(&txn.tx_class, &scope);
        // The stage judges a role-guarded transition against the writer's roles.
        request.user_roles = txn.tx_class.user_roles.clone();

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
                // This dispatch STAGES the txn (validate + buffer, no apply);
                // its response carries the local commit vote.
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
            self.dispatch_sequenced(txn_id, DispatchStep::StageStatic, request)
        {
            self.fail_dispatch_step(txn_id, DispatchStep::StageStatic, error);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_cluster::calvin::{AbortReason, CalvinCompletionRegistry, SequencerEntry};

    use super::*;
    use crate::control::cluster::calvin::scheduler::driver::core::test_proposer::{
        CapturingProposer, lead_data_group,
    };
    use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
        build_test_scheduler_with_data_side, make_local_write_txn, test_coll_vshard,
    };
    use crate::control::cluster::calvin::scheduler::driver::types::CommitState;

    /// The static stage request carries the slice's pins: the pin of the
    /// collection it writes, and the CRS pin. The pending scope holds the
    /// same pins for the resolve and the redo.
    #[tokio::test]
    async fn the_stage_request_carries_the_slice_pins() {
        let registry = CalvinCompletionRegistry::new_detached();
        let (mut scheduler, _dir, mut data_side) =
            build_test_scheduler_with_data_side(test_coll_vshard(), registry);
        let txn_id = TxnId::new(5, 0);

        scheduler.dispatch_txn(make_local_write_txn(5, 0), txn_id, txn_id);

        let mut stage = None;
        while let Ok(request) = data_side.request_rx.try_pop() {
            if matches!(
                request.inner.plan,
                PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic { .. })
            ) {
                stage = Some(request.inner);
            }
        }
        let stage = stage.expect("the stage reaches the Data Plane");
        let pins = stage.config_pins.expect("the stage carries pins");
        let names: Vec<&str> = pins
            .configs
            .iter()
            .map(|pin| pin.key.collection.as_str())
            .collect();
        assert_eq!(names, vec!["test_coll"]);
        assert!(pins.pinned());
        assert_eq!(
            scheduler
                .pending
                .get(&txn_id)
                .map(|pending| Arc::clone(&pending.scope.pins)),
            Some(pins)
        );
    }

    /// A write slice of a class that carries no pins is malformed. The
    /// leader rejects its plans and votes abort, and nothing stages.
    #[tokio::test]
    async fn a_write_slice_of_an_unpinned_class_is_rejected() {
        let registry = CalvinCompletionRegistry::new_detached();
        let (mut scheduler, _dir, mut data_side) =
            build_test_scheduler_with_data_side(test_coll_vshard(), registry);
        let proposer = CapturingProposer::accepting();
        scheduler.sequencer_proposer = proposer.clone();
        lead_data_group(&mut scheduler);
        let txn_id = TxnId::new(6, 0);
        let mut txn = make_local_write_txn(6, 0);
        Arc::make_mut(&mut txn.tx_class).set_config_pins(nodedb_types::WireBytes::default());

        scheduler.dispatch_txn(txn, txn_id, txn_id);

        assert_eq!(
            scheduler.pending.get(&txn_id).map(|p| p.commit_state),
            Some(CommitState::AwaitingVerdict)
        );
        assert!(proposer.accepted().contains(&SequencerEntry::AbortVote {
            epoch: 6,
            position: 0,
            vshard: test_coll_vshard(),
            reason: AbortReason::PlanRejected,
            refusal: None,
        }));
        while let Ok(request) = data_side.request_rx.try_pop() {
            assert!(
                !matches!(
                    request.inner.plan,
                    PhysicalPlan::Meta(MetaOp::CalvinExecuteStatic { .. })
                ),
                "an unpinned write slice never stages"
            );
        }
    }
}
