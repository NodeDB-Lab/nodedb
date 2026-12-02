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
        let (materialized, staged) = {
            let engine = match self.get_crdt_engine(task.request.database_id, tenant_id) {
                Ok(e) => e,
                Err(e) => {
                    warn!(core = self.core_id, error = %e, "failed to create CRDT engine");
                    return self.response_error(task, ErrorCode::from(e));
                }
            };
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
            (materialized, staged)
        };
        // Engine borrow dropped here. Project the merged row: a present row
        // as a put, a row the import deleted as a delete. A row that does
        // not encode or a projection that does not land undoes the staged
        // install, so nothing was applied.
        let materialized = match materialized {
            Ok(Some(merged)) => self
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
                .map_err(|error| LocalRefusal::Unprojected { error }),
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
pub(in crate::data::executor::handlers::control::crdt_apply) mod tests {
    use loro::LoroValue;
    use nodedb_types::Surrogate;

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

    /// A distinct bound surrogate per document id, so two documents never
    /// project onto one sparse row.
    fn document_surrogate(document_id: &str) -> Surrogate {
        let sum = document_id.bytes().fold(1u32, |acc, byte| {
            acc.wrapping_mul(31).wrapping_add(u32::from(byte))
        });
        Surrogate::new(sum.max(1))
    }

    pub(in crate::data::executor::handlers::control::crdt_apply) fn params<'a>(
        document_id: &'a str,
        delta: &'a [u8],
    ) -> CrdtApplyParams<'a> {
        CrdtApplyParams {
            collection: "docs",
            document_id,
            delta,
            surrogate: document_surrogate(document_id),
            peer_id: 7,
            provenance: None,
            constraint_version_required: 0,
            expected_frontier_digest: None,
            auth_user_id: 0,
            auth_device_id: 0,
            auth_seq_no: 0,
            delta_signature: [0; 32],
            signing_required: false,
            valid_time: Default::default(),
            interval_only: false,
        }
    }

    fn two_row_delta() -> Vec<u8> {
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        for row in ["one", "two"] {
            source
                .upsert("docs", row, &[("value", LoroValue::String(row.into()))])
                .expect("source write");
        }
        source.export_snapshot().expect("source snapshot")
    }

    /// Every stored version of the sparse row `document_id` of `docs`.
    fn row_versions(core: &CoreLoop, task: &ExecutionTask, document_id: &str) -> usize {
        let key = crate::engine::document::store::StorageKey::for_surrogate(document_surrogate(
            document_id,
        ));
        let mut versions = 0;
        core.sparse
            .versioned_for_each_version(
                task.request.database_id.as_u64(),
                task.request.tenant_id.as_u64(),
                "docs",
                |row, _, _| {
                    if *row == key {
                        versions += 1;
                    }
                    Ok(())
                },
            )
            .expect("scan versions");
        versions
    }

    /// A re-delivered delta imports no Loro operation, so it adds no row
    /// version: the materialized row keeps the one version its first
    /// delivery wrote.
    #[test]
    fn a_redelivered_delta_adds_no_row_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        source
            .upsert("docs", "one", &[("value", LoroValue::String("one".into()))])
            .expect("source write");
        let delta = source.export_snapshot().expect("source snapshot");

        let first = core.apply_crdt_local(&task, params("one", &delta));
        assert_eq!(first.status, Status::Ok, "got {:?}", first.error_code);
        assert_eq!(row_versions(&core, &task, "one"), 1);

        let again = core.apply_crdt_local(&task, params("one", &delta));
        assert_eq!(again.status, Status::Ok, "got {:?}", again.error_code);
        assert_eq!(
            row_versions(&core, &task, "one"),
            1,
            "a re-delivered delta must not add history"
        );
    }

    /// A delta that deletes its row closes the projected row. The row gains
    /// a tombstone version and reads as absent.
    #[test]
    fn a_delta_that_deletes_its_row_writes_a_tombstone_version() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        source
            .upsert("docs", "one", &[("value", LoroValue::String("one".into()))])
            .expect("source write");
        let upsert = source.export_snapshot().expect("source snapshot");
        let applied = core.apply_crdt_local(&task, params("one", &upsert));
        assert_eq!(applied.status, Status::Ok, "got {:?}", applied.error_code);
        assert_eq!(row_versions(&core, &task, "one"), 1);

        let before_delete = source.oplog_version_vector();
        source.delete("docs", "one").expect("source delete");
        let delete = source
            .export_updates_since(&before_delete)
            .expect("delete delta");
        let deleted = core.apply_crdt_local(&task, params("one", &delete));
        assert_eq!(deleted.status, Status::Ok, "got {:?}", deleted.error_code);

        assert_eq!(
            row_versions(&core, &task, "one"),
            2,
            "the delete appends a tombstone version"
        );
        let key =
            crate::engine::document::store::StorageKey::for_surrogate(document_surrogate("one"));
        assert!(
            core.sparse
                .get(
                    task.request.database_id.as_u64(),
                    task.request.tenant_id.as_u64(),
                    "docs",
                    &key,
                )
                .expect("sparse read")
                .is_none(),
            "the deleted row reads as absent"
        );
    }

    /// A delta that deletes a row the projection never held projects
    /// nothing and is no error.
    #[test]
    fn a_delta_deleting_an_unprojected_row_projects_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        source
            .upsert("docs", "one", &[("value", LoroValue::String("one".into()))])
            .expect("source write");
        source.delete("docs", "one").expect("source delete");
        let delta = source.export_snapshot().expect("source snapshot");

        let response = core.apply_crdt_local(&task, params("one", &delta));

        assert_eq!(response.status, Status::Ok, "got {:?}", response.error_code);
        assert_eq!(
            row_versions(&core, &task, "one"),
            0,
            "a row the projection never held gains no version"
        );
    }

    /// A delta whose row does not project into the sparse store is refused,
    /// and the CRDT document goes back to exactly what it was: the CRDT
    /// state never runs ahead of its projection.
    #[test]
    fn a_delta_whose_projection_fails_is_undone() {
        use crate::engine::document::store::{CollectionConfig, IndexPath, StorageKey};
        use crate::types::{DatabaseId, TenantId};

        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        source
            .upsert(
                "docs",
                "one",
                &[("value", LoroValue::String("first".into()))],
            )
            .expect("source write");
        let first = source.export_snapshot().expect("first delta");
        let applied = core.apply_crdt_local(&task, params("one", &first));
        assert_eq!(applied.status, Status::Ok, "got {:?}", applied.error_code);

        // The next projection of the row fails: the collection gets an index
        // path and its stored row an undecodable body, so the write that
        // diffs the prior row's index entries refuses.
        let mut config = CollectionConfig::new("docs");
        config.index_paths.push(IndexPath::new("value"));
        core.doc_configs.insert(
            (DatabaseId::DEFAULT, TenantId::new(1), "docs".to_string()),
            config,
        );
        core.maintain_registered_paths_for_test();
        let key = StorageKey::for_surrogate(document_surrogate("one"));
        let db = task.request.database_id.as_u64();
        let tid = task.request.tenant_id.as_u64();
        core.sparse
            .put(db, tid, "docs", &key, &[0xc1], core.bitemporal_ordinal())
            .expect("overwrite the stored row");
        core.doc_cache.invalidate(db, tid, "docs", &key);

        let engine_key = (task.request.database_id, task.request.tenant_id);
        let before = core.crdt_engines.get(&engine_key).map(|engine| {
            (
                engine.read_row_deep("docs", "one"),
                engine.version_vector_json("docs").expect("version"),
            )
        });
        source
            .upsert(
                "docs",
                "one",
                &[("value", LoroValue::String("second".into()))],
            )
            .expect("source write");
        let second = source
            .export_updates_since(&source_version_after(&first))
            .expect("second delta");
        let refused = core.apply_crdt_local(&task, params("one", &second));
        assert_eq!(refused.status, Status::Error, "the projection fails");

        let after = core.crdt_engines.get(&engine_key).map(|engine| {
            (
                engine.read_row_deep("docs", "one"),
                engine.version_vector_json("docs").expect("version"),
            )
        });
        assert_eq!(after, before, "the apply is undone");
    }

    /// The version a fresh document reaches after importing `snapshot`.
    fn source_version_after(snapshot: &[u8]) -> loro::VersionVector {
        let state = nodedb_crdt::CrdtState::new(99).expect("state");
        state.import(snapshot).expect("import");
        state.oplog_version_vector()
    }

    /// A delta whose document carries no surrogate is refused before the
    /// import, so no row exists afterwards.
    #[test]
    fn a_delta_without_a_surrogate_imports_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let source = nodedb_crdt::CrdtState::new(42).expect("source state");
        source
            .upsert("docs", "one", &[("value", LoroValue::String("one".into()))])
            .expect("source write");
        let delta = source.export_snapshot().expect("source snapshot");
        let unbound = CrdtApplyParams {
            surrogate: Surrogate::ZERO,
            ..params("one", &delta)
        };

        let response = core.apply_crdt_local(&task, unbound);

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedPrevalidation { .. })
            ),
            "got {:?}",
            response.error_code
        );
        let key = (task.request.database_id, task.request.tenant_id);
        let imported = core
            .crdt_engines
            .get(&key)
            .is_some_and(|engine| engine.row_exists("docs", "one"));
        assert!(!imported, "an unbound delta must not reach the CRDT state");
    }

    /// A delta with no named target is refused before the import. The
    /// refusal code claims nothing applied, so no row can exist afterwards.
    #[test]
    fn a_delta_without_a_target_document_imports_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let delta = two_row_delta();

        let response = core.apply_crdt_local(&task, params("", &delta));

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedConstraint { .. })
            ),
            "got {:?}",
            response.error_code
        );
        let key = (task.request.database_id, task.request.tenant_id);
        let imported = core.crdt_engines.get(&key).is_some_and(|engine| {
            engine.row_exists("docs", "one") || engine.row_exists("docs", "two")
        });
        assert!(!imported, "a refused delta must not reach the CRDT state");
    }

    /// A delta that writes rows beyond its named target is refused as
    /// malformed, and neither row is imported.
    #[test]
    fn a_delta_writing_a_foreign_row_imports_no_row() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let delta = two_row_delta();

        let response = core.apply_crdt_local(&task, params("one", &delta));

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedPrevalidation { .. })
            ),
            "got {:?}",
            response.error_code
        );
        let key = (task.request.database_id, task.request.tenant_id);
        let imported = core.crdt_engines.get(&key).is_some_and(|engine| {
            engine.row_exists("docs", "one") || engine.row_exists("docs", "two")
        });
        assert!(!imported, "a refused delta must not reach the CRDT state");
    }

    pub(in crate::data::executor::handlers::control::crdt_apply) fn users_params<'a>(
        document_id: &'a str,
        delta: &'a [u8],
    ) -> CrdtApplyParams<'a> {
        CrdtApplyParams {
            collection: "users",
            ..params(document_id, delta)
        }
    }

    pub(in crate::data::executor::handlers::control::crdt_apply) fn user_delta(
        peer: u64,
        row_id: &str,
        email: &str,
    ) -> Vec<u8> {
        let source = nodedb_crdt::CrdtState::new(peer).expect("source state");
        source
            .upsert(
                "users",
                row_id,
                &[("email", LoroValue::String(email.into()))],
            )
            .expect("source write");
        source.export_snapshot().expect("source snapshot")
    }

    pub(in crate::data::executor::handlers::control::crdt_apply) fn task_at(
        lsn: u64,
    ) -> ExecutionTask {
        ExecutionTask::with_wal_lsn(
            make_default_task().request,
            Some(crate::types::Lsn::new(lsn)),
        )
    }

    /// Install a UNIQUE email constraint under a strict policy, so a clash
    /// is a rejection.
    pub(in crate::data::executor::handlers::control::crdt_apply) fn install_unique_email(
        core: &mut CoreLoop,
        task: &ExecutionTask,
    ) {
        let engine = core
            .get_crdt_engine(task.request.database_id, task.request.tenant_id)
            .expect("engine");
        assert!(
            engine
                .set_collection_constraints(
                    "users",
                    1,
                    vec![nodedb_crdt::Constraint {
                        name: "users_email_unique".into(),
                        collection: "users".into(),
                        field: "email".into(),
                        kind: nodedb_crdt::ConstraintKind::Unique,
                    }],
                )
                .expect("constraint install")
        );
        engine
            .set_collection_policy_typed("users", nodedb_crdt::policy::CollectionPolicy::strict());
    }

    /// Seed row `a`, then apply row `b` with the same email at `lsn`.
    fn reject_duplicate_email(core: &mut CoreLoop, lsn: u64) -> Response {
        let seed = task_at(lsn - 1);
        install_unique_email(core, &seed);
        let first = user_delta(2, "a", "x@y.com");
        assert_eq!(
            core.apply_crdt_local(&seed, users_params("a", &first))
                .status,
            Status::Ok
        );
        let second = user_delta(3, "b", "x@y.com");
        core.apply_crdt_local(&task_at(lsn), users_params("b", &second))
    }

    pub(in crate::data::executor::handlers::control::crdt_apply) fn dead_letters(
        core: &mut CoreLoop,
    ) -> Vec<nodedb_crdt::DeadLetter> {
        let task = make_default_task();
        core.get_crdt_engine(task.request.database_id, task.request.tenant_id)
            .expect("engine")
            .dead_letters()
            .cloned()
            .collect()
    }

    /// A delta rejected by a constraint is refused with the constraint, the
    /// row stays absent, and one dead-letter entry is stored for its record.
    #[test]
    fn a_constraint_rejection_is_refused_and_stores_its_dead_letter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());

        let response = reject_duplicate_email(&mut core, 11);

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
            ),
            "got {:?}",
            response.error_code
        );
        let task = make_default_task();
        let db = task.request.database_id;
        let tenant = task.request.tenant_id;
        assert!(
            core.crdt_engines
                .get(&(db, tenant))
                .is_some_and(|engine| !engine.row_exists("users", "b")),
            "a rejected delta must not reach the CRDT state"
        );
        let live = dead_letters(&mut core);
        assert_eq!(live.len(), 1);
        assert_eq!(live[0].source_lsn, Some(11));
        assert_eq!(
            core.sparse
                .load_crdt_dead_letters(db.as_u64(), tenant.as_u64())
                .expect("load"),
            live
        );
    }

    /// A rejected delta whose dead-letter entry the store refuses is a
    /// retryable error, and the queue keeps no entry storage lacks.
    #[test]
    fn a_rejection_whose_dead_letter_the_store_refuses_is_a_retryable_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let seed = task_at(20);
        install_unique_email(&mut core, &seed);
        let first = user_delta(2, "a", "x@y.com");
        assert_eq!(
            core.apply_crdt_local(&seed, users_params("a", &first))
                .status,
            Status::Ok
        );
        core.sparse.break_crdt_dead_letter_table_for_test();

        let second = user_delta(3, "b", "x@y.com");
        let response = core.apply_crdt_local(&task_at(21), users_params("b", &second));

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RetryableRefusal { reason }) if reason.contains("could not be stored")
            ),
            "got {:?}",
            response.error_code
        );
        assert!(
            core.crdt_engines
                .get(&(seed.request.database_id, seed.request.tenant_id))
                .is_some_and(|engine| !engine.row_exists("users", "b")),
            "a refused delta must not reach the CRDT state"
        );
        assert!(dead_letters(&mut core).is_empty(), "nothing queued");
    }

    /// A rejected delta the full dead-letter queue refuses is refused as a
    /// retryable error, not as a constraint verdict: nothing records it, so
    /// the sender keeps it. No entry is stored for its record.
    #[test]
    fn a_rejection_the_full_dead_letter_queue_refuses_is_a_retryable_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        let seed = task_at(20);
        install_unique_email(&mut core, &seed);
        let first = user_delta(2, "a", "x@y.com");
        assert_eq!(
            core.apply_crdt_local(&seed, users_params("a", &first))
                .status,
            Status::Ok
        );
        core.get_crdt_engine(seed.request.database_id, seed.request.tenant_id)
            .expect("engine")
            .fill_dead_letter_queue_for_test();

        let second = user_delta(3, "b", "x@y.com");
        let response = core.apply_crdt_local(&task_at(21), users_params("b", &second));

        assert_eq!(response.status, Status::Error);
        assert!(
            matches!(
                response.error_code.as_deref(),
                Some(ErrorCode::RetryableRefusal { reason }) if reason.contains("dead-letter")
            ),
            "got {:?}",
            response.error_code
        );
        let db = seed.request.database_id;
        let tenant = seed.request.tenant_id;
        assert!(
            core.crdt_engines
                .get(&(db, tenant))
                .is_some_and(|engine| !engine.row_exists("users", "b")),
            "a refused delta must not reach the CRDT state"
        );
        assert!(
            core.sparse
                .load_crdt_dead_letters(db.as_u64(), tenant.as_u64())
                .expect("load")
                .is_empty(),
            "no dead-letter entry exists for the refused record"
        );
    }

    /// After a restart the queue holds the entries the live path stored. A
    /// record that rejects again keeps its one entry.
    #[test]
    fn a_restart_restores_the_live_dead_letters_without_duplicates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let live = {
            let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
            assert_eq!(reject_duplicate_email(&mut core, 11).status, Status::Error);
            dead_letters(&mut core)
        };

        let (mut core, _request_tx, _response_rx) = make_core_with_dir(dir.path());
        assert_eq!(dead_letters(&mut core), live);

        assert_eq!(reject_duplicate_email(&mut core, 11).status, Status::Error);
        assert_eq!(dead_letters(&mut core), live, "the record keeps one entry");
    }
}
