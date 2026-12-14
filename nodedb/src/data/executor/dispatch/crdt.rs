// SPDX-License-Identifier: BUSL-1.1

//! CRDT operation dispatch.

use crate::bridge::envelope::Response;
use nodedb_physical::physical_plan::CrdtOp;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    pub(super) fn dispatch_crdt(&mut self, task: &ExecutionTask, op: &CrdtOp) -> Response {
        // A list op names a bound document. One carrying `Surrogate::ZERO` is
        // refused before it touches the document.
        if let CrdtOp::ListInsert {
            collection,
            surrogate,
            ..
        }
        | CrdtOp::ListDelete {
            collection,
            surrogate,
            ..
        }
        | CrdtOp::ListMove {
            collection,
            surrogate,
            ..
        } = op
            && let Some(refusal) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "crdt list",
                    collection.as_str(),
                    *surrogate,
                )
        {
            return self.response_error(task, refusal);
        }
        match op {
            CrdtOp::Read {
                collection,
                document_id,
            } => self.execute_crdt_read(task, collection.as_str(), document_id),

            CrdtOp::PreviewApply {
                collection,
                document_id,
                delta,
                interval_only,
            } => self.execute_crdt_preview_apply(
                task,
                collection.as_str(),
                document_id,
                delta,
                *interval_only,
            ),

            CrdtOp::Apply {
                collection,
                document_id,
                delta,
                peer_id,
                mutation_id: _,
                surrogate,
                provenance,
                constraint_version_required,
                expected_frontier_digest,
                valid_time,
            } => self.execute_crdt_apply(
                task,
                crate::data::executor::handlers::control::crdt_apply::CrdtApplyParams {
                    collection: collection.as_str(),
                    document_id,
                    delta,
                    surrogate: *surrogate,
                    peer_id: *peer_id,
                    provenance: provenance.as_ref(),
                    constraint_version_required: *constraint_version_required,
                    expected_frontier_digest: *expected_frontier_digest,
                    auth_user_id: 0,
                    auth_device_id: 0,
                    auth_seq_no: 0,
                    delta_signature: [0; 32],
                    signing_required: false,
                    valid_time: *valid_time,
                    interval_only: false,
                },
            ),

            CrdtOp::ApplyAuthenticated {
                collection,
                document_id,
                delta,
                peer_id,
                mutation_id: _,
                surrogate,
                provenance,
                constraint_version_required,
                expected_frontier_digest,
                auth_user_id,
                auth_device_id,
                auth_seq_no,
                delta_signature,
                signing_required,
                valid_time,
                interval_only,
            } => self.execute_crdt_apply(
                task,
                crate::data::executor::handlers::control::crdt_apply::CrdtApplyParams {
                    collection: collection.as_str(),
                    document_id,
                    delta,
                    surrogate: *surrogate,
                    peer_id: *peer_id,
                    provenance: Some(provenance),
                    constraint_version_required: *constraint_version_required,
                    expected_frontier_digest: *expected_frontier_digest,
                    auth_user_id: *auth_user_id,
                    auth_device_id: *auth_device_id,
                    auth_seq_no: *auth_seq_no,
                    delta_signature: *delta_signature,
                    signing_required: *signing_required,
                    valid_time: *valid_time,
                    interval_only: *interval_only,
                },
            ),

            CrdtOp::ImportSnapshot {
                tenant_id,
                collection,
                bytes,
            } => self.execute_crdt_import_snapshot(task, *tenant_id, collection.as_str(), bytes),

            CrdtOp::SetPolicy {
                collection,
                policy_json,
            } => self.execute_set_collection_policy(task, collection.as_str(), policy_json),

            CrdtOp::GetPolicy { collection } => {
                self.execute_get_collection_policy(task, collection.as_str())
            }

            CrdtOp::SetConstraints {
                collection,
                constraint_version,
                constraints,
            } => self.execute_crdt_set_constraints(
                task,
                collection.as_str(),
                *constraint_version,
                constraints,
            ),

            CrdtOp::DropConstraints {
                collection,
                constraint_version,
            } => self.execute_crdt_drop_constraints(task, collection.as_str(), *constraint_version),

            CrdtOp::ReadConstraints { collection } => {
                self.execute_crdt_read_constraints(task, collection.as_str())
            }

            CrdtOp::ReadAtVersion {
                collection,
                document_id,
                version_vector_json,
            } => self.execute_crdt_read_at_version(
                task,
                collection.as_str(),
                document_id,
                version_vector_json,
            ),

            CrdtOp::GetVersionVector { collection } => {
                self.execute_crdt_get_version_vector(task, collection.as_str())
            }

            CrdtOp::ExportDelta {
                collection,
                from_version_json,
            } => self.execute_crdt_export_delta(task, collection.as_str(), from_version_json),

            CrdtOp::RestoreToVersion {
                collection,
                document_id,
                target_version_json,
                surrogate: _,
            } => self.execute_crdt_restore(
                task,
                collection.as_str(),
                document_id,
                target_version_json,
            ),

            CrdtOp::BuildMergeDelta {
                collection,
                source_id,
                target_id,
            } => {
                self.execute_crdt_build_merge_delta(task, collection.as_str(), source_id, target_id)
            }

            CrdtOp::CompactAtVersion {
                collection,
                target_version_json,
            } => self.execute_crdt_compact(task, collection.as_str(), target_version_json),

            CrdtOp::ListInsert {
                collection,
                document_id,
                list_path,
                index,
                fields,
                surrogate,
            } => self.execute_crdt_list_insert(
                task,
                crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                    collection: collection.as_str(),
                    document_id,
                    list_path,
                    surrogate: *surrogate,
                },
                *index,
                fields,
            ),

            CrdtOp::ListDelete {
                collection,
                document_id,
                list_path,
                index,
                surrogate,
            } => self.execute_crdt_list_delete(
                task,
                crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                    collection: collection.as_str(),
                    document_id,
                    list_path,
                    surrogate: *surrogate,
                },
                *index,
            ),

            CrdtOp::ListMove {
                collection,
                document_id,
                list_path,
                from_index,
                to_index,
                surrogate,
            } => self.execute_crdt_list_move(
                task,
                crate::data::executor::handlers::control::crdt_list::CrdtListTarget {
                    collection: collection.as_str(),
                    document_id,
                    list_path,
                    surrogate: *surrogate,
                },
                *from_index,
                *to_index,
            ),

            CrdtOp::DocUpsert {
                collection,
                document_id,
                fields,
                surrogate,
                partial,
                // Decides the client's command tag only; the write is the same.
                verb: _,
                valid_time,
                returning,
                rls_filters,
            } => self.execute_crdt_doc_upsert(
                task,
                crate::data::executor::handlers::control::crdt_doc::CrdtDocUpsert {
                    collection: collection.as_str(),
                    document_id,
                    fields,
                    surrogate: *surrogate,
                    partial: *partial,
                    valid_time: *valid_time,
                    returning: returning.as_ref(),
                    rls_filters,
                    judge_guards: true,
                },
            ),

            CrdtOp::DocDelete {
                collection,
                document_id,
                surrogate,
                returning,
                rls_filters,
            } => self.execute_crdt_doc_delete(
                task,
                crate::data::executor::handlers::control::crdt_doc::CrdtDocDelete {
                    collection: collection.as_str(),
                    document_id,
                    surrogate: *surrogate,
                    returning: returning.as_ref(),
                    rls_filters,
                },
            ),

            CrdtOp::DocDeleteMany {
                collection,
                targets,
                returning,
                rls_filters,
            } => self.execute_crdt_doc_delete_many(
                task,
                crate::data::executor::handlers::control::crdt_doc_delete_many::CrdtDocDeleteMany {
                    collection: collection.as_str(),
                    targets,
                    returning: returning.as_ref(),
                    rls_filters,
                },
            ),

            CrdtOp::DocTruncate {
                collection,
                // Sequences restart on the Control Plane after the commit.
                restart_identity: _,
                declared_primary_key,
            } => self.execute_crdt_doc_truncate(
                task,
                collection.as_str(),
                declared_primary_key.as_deref(),
            ),
        }
    }
}
