// SPDX-License-Identifier: BUSL-1.1

//! Apply-and-validate a peer delta on the sync path.
//!
//! Unlike the bare [`TenantCrdtEngine::apply_committed_delta`] import, this
//! path applies into a detached candidate, re-reads the rows the delta
//! *actually* wrote, and validates each against installed constraints. Only a
//! clean candidate replaces authoritative state. A violation is routed to the
//! dead-letter queue and surfaced as a deterministic [`ViolationType`].

use nodedb_crdt::state::CrdtState;
use nodedb_crdt::validator::{ValidationOutcome, Violation};
use nodedb_types::sync::violation::ViolationType;

use super::apply_rejection::violation_to_type;
use super::apply_target::ApplyTarget;
use super::core::{TenantCrdtEngine, loro_root};

/// Server-derived signing context for an externally synchronized delta.
pub struct DeltaSigningAdmission {
    pub auth: nodedb_crdt::CrdtAuthContext,
    pub required: bool,
    /// The Control Plane verified this signature against the authenticated
    /// session's catalog-backed key before constructing the authenticated
    /// physical-plan variant. WAL/Raft replay preserves that admission result.
    pub preverified: bool,
}

/// The delta a validated apply imports, and where it lands.
struct ValidatedDelta<'a> {
    collection: &'a str,
    delta: &'a [u8],
    target: ApplyTarget<'a>,
    peer_id: u64,
}

/// The state a staged clean apply displaced, held until its caller keeps or
/// undoes the apply. Dropping it keeps the apply.
#[must_use = "keep the apply with confirm_install or undo it with rollback_install"]
pub struct StagedInstall {
    pub(super) collection: String,
    /// The authoritative state before the apply. `None`: the collection had
    /// no state.
    pub(super) previous: Option<CrdtState>,
    /// The applied delta, for the displaced state to take on confirm.
    pub(super) delta: Vec<u8>,
    /// Whether the delta imports as a local snapshot (a collection target).
    pub(super) local: bool,
}

/// Outcome of applying and validating one peer delta.
#[derive(Debug)]
pub enum ValidatedApplyOutcome {
    /// The delta imported and every row it wrote satisfied its constraints.
    ///
    /// `write_set` lists the `(collection, row_id)` pairs the delta actually
    /// wrote. The caller inspects it to enforce the one-document-per-delta
    /// sync contract: cross-engine identity binds exactly one Control-Plane
    /// surrogate per delta, so the Data Plane can only materialize the single
    /// frame-declared row. A delta that wrote other or additional rows (a
    /// client that coalesced N upserts into one delta) must be rejected
    /// loudly — materializing just one row would silently drop the rest.
    ///
    /// `imported_ops` is how many operations the delta actually contributed.
    /// Zero means the CRDT merge trimmed the whole delta as already-known: the
    /// document did not move, so the caller must not report the write as
    /// applied. That is correct and expected for an idempotent replay, and it
    /// is also exactly what a peer-id collision looks like — two replicas
    /// claiming one peer id write into overlapping `(peer, counter)` ranges and
    /// the second one's operations are discarded as duplicates of the first's.
    Clean {
        write_set: Vec<(String, String)>,
        imported_ops: usize,
    },
    /// The candidate violated a constraint and was discarded. The violation
    /// is in the DLQ and translated for the caller.
    Rejected(ViolationType),
    /// The candidate violated a constraint and was discarded, and the DLQ
    /// refused its entry. Nothing applied and nothing on this node records
    /// the delta, so the caller refuses it as an error and the sender keeps it.
    DeadLetterRefused {
        violation: ViolationType,
        error: nodedb_crdt::CrdtError,
    },
    /// The delta bytes could not be imported (corrupt / undecodable). Treated
    /// as an idempotent no-op so the stream is not wedged.
    Malformed,
    /// A row the delta writes holds a value that does not decode through
    /// `nodedb_crdt::loro_value`: a Loro binary that is not a tagged value.
    /// The candidate is discarded unapplied. The same bytes fail the same
    /// way forever, so the caller refuses the delta terminally and names the
    /// value.
    UndecodableValue {
        /// The decode error, naming the value.
        error: nodedb_crdt::CrdtError,
    },
    /// The delta's causal predecessors are absent from this collection's
    /// document, so Loro buffered its operations as pending and the applied
    /// state did not move.
    ///
    /// Distinct from [`Self::Malformed`]: malformed bytes can never apply and
    /// are safely skipped, whereas these operations are well-formed and simply
    /// arrived without their history. Treating them as a no-op would advance
    /// the high-water-mark past a write that was never applied — the silent
    /// data-loss path. The caller must refuse the delta instead.
    PendingDependencies,
    /// This node could not build the detached candidate the delta validates
    /// in: exporting or seeding the collection's document failed. Nothing
    /// applied, and the failure says nothing about the delta, so the caller
    /// refuses it retryably and never as malformed.
    CandidateUnavailable {
        /// Why the export or seed failed.
        error: nodedb_crdt::CrdtError,
    },
}

impl TenantCrdtEngine {
    /// Import a peer delta, then validate the rows it wrote against installed
    /// constraints.
    ///
    /// Import and validation occur on a detached candidate. A violating row is
    /// routed to the DLQ without mutating authoritative state, and a corrupt
    /// blob returns [`ValidatedApplyOutcome::Malformed`].
    ///
    /// `target` names what the delta writes. A document target binds the
    /// sender's claimed row, so its UNIQUE / FK probes reference the correct
    /// cross-engine identity. A snapshot import targets the whole collection.
    pub fn apply_committed_delta_validated(
        &mut self,
        collection: &str,
        delta: &[u8],
        target: ApplyTarget<'_>,
        peer_id: u64,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> ValidatedApplyOutcome {
        self.apply_committed_delta_authenticated(
            collection,
            delta,
            target,
            peer_id,
            DeltaSigningAdmission {
                auth: nodedb_crdt::CrdtAuthContext::default(),
                required: false,
                preverified: false,
            },
            crs,
        )
    }

    /// Apply a sync delta after enforcing the catalog-owned signing policy.
    pub fn apply_committed_delta_authenticated(
        &mut self,
        collection: &str,
        delta: &[u8],
        target: ApplyTarget<'_>,
        peer_id: u64,
        admission: DeltaSigningAdmission,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> ValidatedApplyOutcome {
        self.apply_validated_inner(
            ValidatedDelta {
                collection,
                delta,
                target,
                peer_id,
            },
            admission,
            crs,
            None,
        )
    }

    /// [`Self::apply_committed_delta_authenticated`] that keeps the state a
    /// clean apply displaced. The caller projects the new state, then keeps
    /// the apply with [`Self::confirm_install`] or puts the displaced state
    /// back with [`Self::rollback_install`]. Any other outcome stages nothing.
    pub fn apply_committed_delta_staged(
        &mut self,
        collection: &str,
        delta: &[u8],
        target: ApplyTarget<'_>,
        peer_id: u64,
        admission: DeltaSigningAdmission,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> (ValidatedApplyOutcome, Option<StagedInstall>) {
        let mut staged = None;
        let outcome = self.apply_validated_inner(
            ValidatedDelta {
                collection,
                delta,
                target,
                peer_id,
            },
            admission,
            crs,
            Some(&mut staged),
        );
        (outcome, staged)
    }

    fn apply_validated_inner(
        &mut self,
        delta: ValidatedDelta<'_>,
        admission: DeltaSigningAdmission,
        crs: &nodedb_crs::CrsContext<'_>,
        staged: Option<&mut Option<StagedInstall>>,
    ) -> ValidatedApplyOutcome {
        let ValidatedDelta {
            collection,
            delta,
            target,
            peer_id,
        } = delta;
        self.last_dead_letter = None;
        if admission.required && admission.auth.delta_signature == [0; 32] {
            return ValidatedApplyOutcome::Malformed;
        }
        if !admission.preverified
            && self
                .validator
                .verify_delta_auth(&admission.auth, delta)
                .is_err()
        {
            return ValidatedApplyOutcome::Malformed;
        }
        let candidate = match self.take_apply_candidate(collection) {
            Ok(candidate) => candidate,
            Err(error) => return ValidatedApplyOutcome::CandidateUnavailable { error },
        };
        let root = loro_root(collection);
        let imported = target.import_with_write_set(&candidate, root, delta);
        let admission = match imported.outcome {
            Ok(admission) => admission,
            // Well-formed operations that arrived without their causal history
            // (their predecessors live in another collection's document, absent
            // from this candidate). Some of the delta stayed pending, so this is
            // NOT a no-op the caller may acknowledge — refusing it preserves the
            // row instead of advancing the high-water-mark past a write that
            // never applied. The candidate is dropped with whatever part did
            // apply, so authoritative state stays unchanged.
            Err(nodedb_crdt::CrdtError::ImportPendingDependencies) => {
                return ValidatedApplyOutcome::PendingDependencies;
            }
            Err(_) => return ValidatedApplyOutcome::Malformed,
        };
        // A write outside the root-map-of-row-maps shape names no row the
        // constraints can check. The candidate is dropped unapplied.
        let write_set = match imported.write_set {
            Ok(write_set) => write_set,
            Err(fault) => return self.reject_shape_fault(collection, delta, peer_id, &fault),
        };
        if write_set
            .iter()
            .any(|(written, row)| written != root || !target.admits_row(row))
        {
            return ValidatedApplyOutcome::Malformed;
        }
        // Every value a written row holds must decode, or no reader of the
        // row can serve it. Checked on the candidate, before it installs.
        for (_, row) in &write_set {
            if let Err(error) = candidate.check_row_values(root, row) {
                return ValidatedApplyOutcome::UndecodableValue { error };
            }
        }
        // A delta names its root. The engine and its callers name the stored
        // collection, so the write-set leaves here under that name.
        let write_set: Vec<(String, String)> = write_set
            .into_iter()
            .map(|(_, row)| (collection.to_owned(), row))
            .collect();

        // Install the candidate only while validation reads it. Keep the exact
        // previous state available for a no-fail rollback on rejection.
        let previous = self.collections.insert(collection.to_owned(), candidate);
        for (coll, row) in &write_set {
            let sg = target.validation_surrogate(row);
            let violation = match self.validate_committed_row(coll, row, sg, crs) {
                ValidationOutcome::Accepted => continue,
                ValidationOutcome::Rejected(violations) => match violations.into_iter().next() {
                    Some(v) => v,
                    None => continue,
                },
                // A CHECK predicate that could not be evaluated (division/modulo
                // by zero) fails closed: roll back and route to the DLQ
                // exactly like a genuine violation — never silently
                // treated as accepted (which the old `let-else` would have done).
                ValidationOutcome::EvalError {
                    constraint_name,
                    error,
                } => Violation {
                    constraint_name,
                    reason: format!("CHECK predicate failed to evaluate: {error}"),
                    hint: nodedb_crdt::dead_letter::CompensationHint::ManualIntervention {
                        reason: format!("CHECK predicate raised an evaluation error: {error}"),
                    },
                },
            };
            let wire = violation_to_type(&violation);
            let outcome = self.dead_letter(coll, delta, peer_id, &violation, wire);
            match previous {
                Some(previous) => {
                    self.collections.insert(collection.to_owned(), previous);
                }
                None => {
                    self.collections.remove(collection);
                }
            }
            return outcome;
        }

        // The candidate is now authoritative. Bring the doc it displaced up to
        // the same version and keep it as the next delta's candidate: it starts
        // identical to authoritative, so the next apply pays the delta rather
        // than another full copy of the collection.
        //
        // Both docs held the same state and take the same delta, so the CRDT
        // merge leaves them identical. If that second import somehow does not
        // land, no candidate is retained and the next apply rebuilds one —
        // slower, never wrong.
        //
        // A staged apply keeps the displaced state for its caller instead, so
        // a projection that fails can put it back.
        if let Some(slot) = staged {
            *slot = Some(StagedInstall {
                collection: collection.to_owned(),
                previous,
                delta: delta.to_vec(),
                local: matches!(target, ApplyTarget::Collection),
            });
        } else if let Some(previous) = previous
            && target.import(&previous, delta).is_ok()
        {
            self.apply_candidates
                .insert(collection.to_owned(), previous);
        }

        ValidatedApplyOutcome::Clean {
            write_set,
            imported_ops: admission.new_operations,
        }
    }
}

#[cfg(test)]
#[path = "apply_validated_tests.rs"]
mod tests;
