// SPDX-License-Identifier: BUSL-1.1

//! Fill the resolvers' params from the wrapped point/bulk write op.
//!
//! Called from `DocumentOp::ResolveWrite`'s dispatch for the six ops whose
//! resolution is a mutation list rather than a classification: `PointUpdate`,
//! `PointDelete`, `Upsert`, `BatchUpsert`, `BulkUpdate`, `BulkDelete`.

use nodedb_physical::physical_plan::{DocumentOp, DocumentResolveOutcome, UpsertValidTime};

use super::bulk::{ResolveBulkDelete, ResolveBulkUpdate};
use super::point::{ResolvePointDelete, ResolvePointUpdate};
use super::upsert::ResolveUpsert;
use super::upsert_batch::ResolveUpsertBatch;
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Resolve `inner` to the mutations it would apply, or `None` when it is
    /// not one of the six point/page/bulk write ops. `None` is not a refusal —
    /// the two join-driven ops resolve to a classification instead.
    pub(in crate::data::executor) fn resolve_document_point_write(
        &self,
        task: &ExecutionTask,
        tid: u64,
        inner: &DocumentOp,
    ) -> Option<Result<DocumentResolveOutcome, ErrorCode>> {
        Some(match inner {
            DocumentOp::PointUpdate {
                collection,
                document_id,
                surrogate,
                updates,
                returning,
                rls_filters,
                rls_write_check,
                resolved_sum_targets,
                declared_primary_key,
                // Decode re-derives this from `document_id.as_bytes()`.
                pk_bytes: _,
                valid_time,
            } => self.resolve_point_update(
                task,
                ResolvePointUpdate {
                    tid,
                    collection: collection.as_str(),
                    document_id,
                    surrogate: *surrogate,
                    updates,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                    declared_primary_key: declared_primary_key.as_deref(),
                    valid_time: *valid_time,
                },
            ),
            DocumentOp::PointDelete {
                collection,
                document_id,
                surrogate,
                returning,
                rls_filters,
                rls_write_check,
                resolved_sum_targets,
                pk_bytes: _,
            } => self.resolve_point_delete(
                task,
                ResolvePointDelete {
                    tid,
                    collection: collection.as_str(),
                    document_id,
                    surrogate: *surrogate,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                },
            ),
            DocumentOp::Upsert {
                collection,
                document_id,
                value,
                on_conflict_updates,
                surrogate,
                rls_write_check,
                returning,
                rls_filters,
                resolved_sum_targets,
                valid_time,
                on_conflict_valid_time,
            } => self.resolve_upsert(
                task,
                ResolveUpsert {
                    tid,
                    collection: collection.as_str(),
                    document_id,
                    surrogate: *surrogate,
                    value,
                    on_conflict_updates,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                    valid_time: UpsertValidTime {
                        row: *valid_time,
                        on_conflict: *on_conflict_valid_time,
                    },
                },
            ),
            DocumentOp::BatchUpsert {
                collection,
                documents,
                surrogates,
                on_conflict_updates,
                rls_write_check,
                returning,
                rls_filters,
                resolved_sum_targets,
                valid_times,
                on_conflict_valid_time,
            } => self.resolve_upsert_batch(
                task,
                ResolveUpsertBatch {
                    tid,
                    collection: collection.as_str(),
                    documents,
                    surrogates,
                    on_conflict_updates,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                    valid_times,
                    on_conflict_valid_time: *on_conflict_valid_time,
                },
            ),
            // OLLP prediction ignored: resolving uses a per-row content
            // precondition instead, proposed single-shard, not via Calvin.
            DocumentOp::BulkUpdate {
                collection,
                filters,
                updates,
                returning,
                rls_filters,
                rls_write_check,
                resolved_sum_targets,
                declared_primary_key,
                ollp_predicted_surrogates: _,
                ollp_predicted_edges: _,
                system_time,
                valid_time,
            } => self.resolve_bulk_update(
                task,
                ResolveBulkUpdate {
                    tid,
                    collection: collection.as_str(),
                    filter_bytes: filters,
                    updates,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                    declared_primary_key: declared_primary_key.as_deref(),
                    system_time,
                    valid_time: *valid_time,
                },
            ),
            DocumentOp::BulkDelete {
                collection,
                filters,
                returning,
                rls_filters,
                rls_write_check,
                resolved_sum_targets,
                ollp_predicted_surrogates: _,
                ollp_predicted_edges: _,
                // Read only by overlay staging; a resolved delete removes rows
                // by storage key.
                declared_primary_key: _,
                system_time,
                limit,
            } => self.resolve_bulk_delete(
                task,
                ResolveBulkDelete {
                    tid,
                    collection: collection.as_str(),
                    filter_bytes: filters,
                    returning: returning.as_ref(),
                    rls_filters,
                    rls_write_check,
                    resolved_sum_targets,
                    system_time,
                },
                *limit,
            ),
            DocumentOp::Merge { .. }
            | DocumentOp::UpdateFromJoin { .. }
            | DocumentOp::ResolveWrite(_)
            | DocumentOp::ResolvedWrite { .. }
            | DocumentOp::PointGet { .. }
            | DocumentOp::PointPut { .. }
            | DocumentOp::PointInsert { .. }
            | DocumentOp::Scan { .. }
            | DocumentOp::RangeScan { .. }
            | DocumentOp::BatchInsert { .. }
            | DocumentOp::InsertSelect { .. }
            | DocumentOp::Register { .. }
            | DocumentOp::RegisterBatch(_)
            | DocumentOp::IndexLookup { .. }
            | DocumentOp::IndexedFetch { .. }
            | DocumentOp::DropIndex { .. }
            | DocumentOp::BackfillIndex { .. }
            | DocumentOp::Truncate { .. }
            | DocumentOp::EstimateCount { .. }
            | DocumentOp::MaterializeScan { .. }
            | DocumentOp::ApplyBalanceDelta { .. } => return None,
        })
    }
}
