// SPDX-License-Identifier: BUSL-1.1

//! The non-sync apply path: SQL and native-client writes, no idempotency gate.
//!
//! There is no waiting sender to answer with a disposition here, so a refusal
//! is returned as a typed error. It still has to say *which kind* of refusal it
//! is: a caller that later grows a retry channel must be able to tell a
//! transient refusal from a permanent one without parsing the message.

use tracing::warn;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::crdt_rejection;
use crate::data::executor::core_loop::fail_stop::FailStopCause;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::handlers::control::crdt_materialize::MergedProjection;
use crate::data::executor::task::ExecutionTask;
use crate::engine::crdt::tenant_state::ValidatedApplyOutcome;
use nodedb_types::sync::violation::ViolationType;

use super::params::{CRDT_PENDING_DEPENDENCIES, CRDT_SINGLE_DOCUMENT_DELTA, CrdtApplyParams};

/// Why a local apply produced no materializable row.
enum LocalRefusal {
    /// Permanent: the delta fails to decode, fails its signature
    /// check, or writes rows outside its frame target. Nothing is imported.
    Malformed,
    /// Nothing applied, but the identical bytes apply once the missing causal
    /// history arrives.
    Retryable { detail: String },
    /// Permanent: a row the delta writes violates a constraint. Nothing
    /// applied, and the delta is in the dead-letter queue.
    Constraint(ViolationType),
    /// A row the delta writes violates a constraint, and the dead-letter
    /// queue refused the delta. Nothing applied and nothing records it, so
    /// the sender keeps it and re-sends once the queue has room.
    DeadLetterRefused { detail: String },
    /// This node could not build the candidate the delta validates in.
    /// Nothing applied, and the delta is not at fault, so the sender re-sends.
    CandidateUnavailable { detail: String },
    /// A written row does not decode, or its projection into the sparse
    /// store failed. Nothing applied: a staged install was undone.
    Unprojected { error: crate::Error },
}

impl CoreLoop {
    pub(super) fn apply_crdt_local(
        &mut self,
        task: &ExecutionTask,
        params: CrdtApplyParams<'_>,
    ) -> Response {
        let crs = self.crs_context();
        let CrdtApplyParams {
            collection,
            document_id,
            delta,
            surrogate,
            peer_id,
            expected_frontier_digest,
            valid_time,
            ..
        } = params;
        let tenant_id = task.request.tenant_id;

        if let Err(e) = collection_vshard(task.request.database_id, collection) {
            return self.response_error(task, e);
        }
        if let Some(expected) = expected_frontier_digest {
            let actual =
                self.current_crdt_frontier_digest(task.request.database_id, tenant_id, collection);
            if expected != actual {
                return self
                    .response_error(task, ErrorCode::CrdtFrontierMismatch { expected, actual });
            }
        }

        // The engine accepts a delta only when every row it writes is the
        // frame target. An empty target admits any row, and the import is
        // installed before its write set is known. Refusing it here keeps
        // the refusal ahead of every state change.
        if document_id.is_empty() {
            return self.response_error(
                task,
                ErrorCode::RejectedConstraint {
                    constraint: CRDT_SINGLE_DOCUMENT_DELTA.to_string(),
                    detail: format!(
                        "a CRDT apply into {collection} must name the one document its delta \
                         writes; nothing was applied"
                    ),
                },
            );
        }
        if let Some(refusal) = crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
            "crdt", collection, surrogate,
        ) {
            return self.response_error(task, refusal);
        }

        // Borrow the engine in a nested block so the &mut borrow is dropped
        // before the sparse write below takes &self. On a Clean apply we read
        // the merged row back and encode it while the borrow is live, carrying
        // the materialized bytes out.
        let mut imported_authoritative = false;
        let (materialized, staged, crdt_bytes) = {
            let engine = match self.get_crdt_engine(task.request.database_id, tenant_id) {
                Ok(e) => e,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to create CRDT engine");
                    return self.response_error(task, ErrorCode::from(e));
                }
            };
            let before_vv = engine.oplog_vv(collection);
            // Staged: the state this apply displaces is kept until the merged
            // row has landed in the sparse store, so a projection that fails
            // puts it back and the CRDT state never runs ahead of it.
            let (outcome, staged) = engine.apply_committed_delta_staged(
                collection,
                delta,
                crate::engine::crdt::tenant_state::ApplyTarget::Document {
                    document_id,
                    surrogate,
                },
                peer_id,
                crate::engine::crdt::tenant_state::DeltaSigningAdmission {
                    auth: nodedb_crdt::CrdtAuthContext::default(),
                    required: false,
                    preverified: false,
                },
                &crs,
            );
            let mut crdt_bytes = Vec::new();
            let materialized = match outcome {
                // Loro names every operation by `(peer, counter)` and trims
                // the ones the document already holds. A re-delivered delta
                // imports no operation: the document did not move, so there
                // is no new row version to materialize.
                ValidatedApplyOutcome::Clean {
                    imported_ops: 0, ..
                } => Ok(None),
                ValidatedApplyOutcome::Clean { .. } => {
                    imported_authoritative = true;
                    crdt_bytes = engine.export_updates_from_bounded(
                        collection,
                        before_vv.as_ref(),
                        nodedb_crdt::state::DEFAULT_MAX_DELTA_BYTES,
                    );
                    Self::encode_merged_row(engine, collection, document_id)
                        .map(Some)
                        .map_err(|error| LocalRefusal::Unprojected { error })
                }
                ValidatedApplyOutcome::UndecodableValue { error } => {
                    Err(LocalRefusal::Unprojected {
                        error: crate::Error::Crdt(error),
                    })
                }
                ValidatedApplyOutcome::Rejected(vt) => Err(LocalRefusal::Constraint(vt)),
                ValidatedApplyOutcome::DeadLetterRefused { violation, error } => {
                    Err(LocalRefusal::DeadLetterRefused {
                        detail: format!(
                            "delta for {collection}/{document_id} violates {violation}, and \
                             the dead-letter queue refused it: {error}; nothing was applied"
                        ),
                    })
                }
                ValidatedApplyOutcome::Malformed => Err(LocalRefusal::Malformed),
                ValidatedApplyOutcome::CandidateUnavailable { error } => {
                    Err(LocalRefusal::CandidateUnavailable {
                        detail: format!(
                            "no apply candidate for {collection}: {error}; delta for \
                             {collection}/{document_id} was not applied"
                        ),
                    })
                }
                ValidatedApplyOutcome::PendingDependencies => {
                    // Nothing was imported: the operations are buffered awaiting
                    // predecessors this collection's document has never seen.
                    // Refuse loudly rather than report a write that did not
                    // happen — and refuse *retryably*, because the identical
                    // bytes land the moment the missing history arrives.
                    Err(LocalRefusal::Retryable {
                        detail: format!(
                            "delta for {collection}/{document_id} depends on operations \
                             absent from this collection's document; nothing was applied"
                        ),
                    })
                }
            };
            (materialized, staged, crdt_bytes)
        };
        // Engine borrow dropped here. Project the merged row: a present row
        // as a put, a row the import deleted as a delete. A row that does
        // not encode or a projection that does not land undoes the staged
        // install, so nothing was applied.
        let materialized = match materialized {
            Ok(Some(merged)) => {
                self.events.pending_crdt_bytes = crdt_bytes;
                let res = self
                    .project_merged_row(
                        task,
                        &MergedProjection {
                            tid: tenant_id.as_u64(),
                            collection,
                            document_id,
                            surrogate,
                            valid_time,
                        },
                        &merged,
                    )
                    .map(|()| Some(merged))
                    .map_err(|error| LocalRefusal::Unprojected { error });
                self.events.pending_crdt_bytes.clear();
                res
            }
            other => other,
        };
        if let Some(staged) = staged {
            let engine = match self.get_crdt_engine(task.request.database_id, tenant_id) {
                Ok(engine) => engine,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if materialized.is_ok() {
                engine.confirm_install(staged);
            } else {
                engine.rollback_install(staged);
                imported_authoritative = false;
            }
        }
        // A clean import changed authoritative state. A refused one did not.
        if imported_authoritative {
            self.checkpoint_coordinator.mark_dirty("crdt", 1);
        }
        match materialized {
            Ok(Some(_)) => {
                if imported_authoritative
                    && let Err(e) = self.note_collection_write(task, collection)
                {
                    self.fail_stop_core(
                        FailStopCause::PostInstallFailed,
                        &format!("crdt apply for '{collection}' failed write note: {e}"),
                    );
                    return self.response_error(task, e);
                }
            }
            // A re-delivered delta imported nothing and projected nothing.
            Ok(None) => {}
            Err(refusal) => {
                let code = match refusal {
                    LocalRefusal::Malformed => {
                        warn!(
                            core = self.core_id,
                            %collection,
                            %document_id,
                            "crdt apply refused a malformed delta"
                        );
                        ErrorCode::RejectedPrevalidation {
                            reason: format!(
                                "delta for {collection}/{document_id} could not be decoded, \
                                 failed its signature check, or wrote rows outside \
                                 {document_id}; nothing was applied"
                            ),
                        }
                    }
                    LocalRefusal::Constraint(violation) => {
                        tracing::debug!(
                            core = self.core_id,
                            %collection,
                            %document_id,
                            reason = %violation,
                            "crdt apply refused: constraint violated"
                        );
                        // The record is cancelled, so replay never reaches
                        // this rejection. Its dead-letter entry is stored
                        // before the refusal is reported. An entry the store
                        // refused is removed from the queue, so nothing
                        // records the delta and the sender keeps it, as for
                        // a queue refusal. The store recorded the refusal in
                        // the black box.
                        match self.store_crdt_dead_letter(
                            task.request.database_id,
                            tenant_id,
                            task.wal_lsn(),
                        ) {
                            Ok(()) => crdt_rejection(collection, document_id, &violation),
                            Err(error) => ErrorCode::RetryableRefusal {
                                reason: format!(
                                    "delta for {collection}/{document_id} violates {violation}, \
                                     and its dead-letter entry could not be stored: {error}; \
                                     nothing was applied"
                                ),
                            },
                        }
                    }
                    LocalRefusal::Retryable { detail } => {
                        warn!(
                            core = self.core_id,
                            %collection,
                            %document_id,
                            constraint = CRDT_PENDING_DEPENDENCIES,
                            detail = %detail,
                            "crdt apply refused retryably: delta depends on absent operations"
                        );
                        ErrorCode::RetryableRefusal { reason: detail }
                    }
                    // The apply recorded the refusal in the black box.
                    LocalRefusal::DeadLetterRefused { detail } => {
                        ErrorCode::RetryableRefusal { reason: detail }
                    }
                    LocalRefusal::Unprojected { error } => {
                        warn!(
                            core = self.core_id,
                            %collection,
                            %document_id,
                            %error,
                            "crdt apply refused: its row does not decode or did not project"
                        );
                        ErrorCode::from(error)
                    }
                    LocalRefusal::CandidateUnavailable { detail } => {
                        warn!(
                            core = self.core_id,
                            %collection,
                            %document_id,
                            detail = %detail,
                            "crdt apply refused retryably: no apply candidate"
                        );
                        ErrorCode::RetryableRefusal { reason: detail }
                    }
                };
                return self.response_error(task, code);
            }
        }
        self.response_ok(task)
    }
}

#[cfg(test)]
#[path = "local_tests.rs"]
pub(in crate::data::executor::handlers::control::crdt_apply) mod tests;
