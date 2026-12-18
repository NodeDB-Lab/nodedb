// SPDX-License-Identifier: BUSL-1.1

//! Grouped decode arm for `ReplicatedWrite` variants that produce
//! `PhysicalPlan::Document`, delegated from `decode/entry.rs`'s grouped match
//! arm to stay under the file size limit. `write` is guaranteed to be one of
//! these variants.

use super::super::decode_sync_engines::decode_returning;
use super::super::types::{BalanceDeltaFields, ReplicatedWrite};
use super::ctx::DecodeCtx;
use super::document;
use super::document::{PointInsertOptions, PutFields, ReturningFields, UpsertExtras};
use super::document_index;
use super::document_join;
use crate::bridge::envelope::PhysicalPlan;

pub(super) fn decode_arm(ctx: &DecodeCtx, write: &ReplicatedWrite) -> crate::Result<PhysicalPlan> {
    let database_id = ctx.database_id;
    match write {
        ReplicatedWrite::PointPut {
            collection,
            document_id,
            value,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
        } => document::point_put(
            database_id,
            collection,
            document_id,
            document::PutBody {
                value,
                valid_time: *valid_time,
                expected_version: None,
            },
            *surrogate,
            resolved_sum_targets,
            PutFields {
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                rls_write_check,
            },
        ),
        ReplicatedWrite::PointPutIfVersion {
            collection,
            document_id,
            value,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
            expected_version,
        } => document::point_put(
            database_id,
            collection,
            document_id,
            document::PutBody {
                value,
                valid_time: *valid_time,
                expected_version: Some(*expected_version),
            },
            *surrogate,
            resolved_sum_targets,
            PutFields {
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                rls_write_check,
            },
        ),

        ReplicatedWrite::PointInsert {
            collection,
            document_id,
            value,
            if_absent,
            surrogate,
            resolved_sum_targets,
            deferred_sum_targets,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
        } => document::point_insert(
            database_id,
            collection,
            document_id,
            value,
            *if_absent,
            *surrogate,
            PointInsertOptions {
                sums: document::SumDecisions {
                    resolved: resolved_sum_targets,
                    deferred: deferred_sum_targets,
                },
                fields: PutFields {
                    returning: ReturningFields {
                        returning: decode_returning(returning)?,
                        rls_filters,
                    },
                    rls_write_check,
                },
                valid_time: *valid_time,
            },
        ),
        ReplicatedWrite::PointDelete {
            collection,
            document_id,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
        } => document::point_delete(
            database_id,
            collection,
            document_id,
            *surrogate,
            resolved_sum_targets,
            ReturningFields {
                returning: decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::PointUpdate {
            collection,
            document_id,
            updates,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
            declared_primary_key,
            valid_time,
        } => document::point_update(
            database_id,
            collection,
            document_id,
            updates,
            *surrogate,
            document::PointUpdateExtras {
                resolved_sum_targets,
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                declared_primary_key: declared_primary_key.clone(),
                valid_time: *valid_time,
            },
        ),
        ReplicatedWrite::DocUpsert {
            collection,
            document_id,
            value,
            on_conflict_updates,
            surrogate,
            resolved_sum_targets,
            returning,
            rls_filters,
            valid_time,
            on_conflict_valid_time,
        } => document::doc_upsert(
            database_id,
            collection,
            document::UpsertRow {
                document_id,
                value,
                surrogate: *surrogate,
                valid_time: *valid_time,
            },
            on_conflict_updates,
            UpsertExtras {
                resolved_sum_targets,
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                on_conflict_valid_time: *on_conflict_valid_time,
            },
        ),
        ReplicatedWrite::DocBatchUpsert {
            collection,
            documents,
            surrogates,
            on_conflict_updates,
            resolved_sum_targets,
            returning,
            rls_filters,
            valid_times,
            on_conflict_valid_time,
        } => document::batch_upsert(
            database_id,
            collection,
            document::BatchUpsertRows {
                documents,
                surrogates,
                valid_times,
            },
            on_conflict_updates,
            UpsertExtras {
                resolved_sum_targets,
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                on_conflict_valid_time: *on_conflict_valid_time,
            },
        ),
        ReplicatedWrite::DocBatchInsert {
            collection,
            documents,
            surrogates,
            if_absent,
            resolved_sum_targets,
            deferred_sum_targets,
            returning,
            rls_filters,
            rls_write_check,
            valid_times,
        } => document::batch_insert(
            database_id,
            collection,
            documents,
            surrogates,
            *if_absent,
            document::BatchInsertExtras {
                resolved: resolved_sum_targets,
                deferred: deferred_sum_targets,
                valid_times,
            },
            PutFields {
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                rls_write_check,
            },
        ),
        ReplicatedWrite::DocTruncate {
            collection,
            restart_identity,
            resolved_sum_targets,
            declared_primary_key,
        } => document::truncate(
            database_id,
            collection,
            *restart_identity,
            resolved_sum_targets,
            declared_primary_key.clone(),
        ),
        ReplicatedWrite::BulkDml {
            collection,
            filters,
            is_update,
            updates,
            resolved_sum_targets,
            returning,
            rls_filters,
            declared_primary_key,
            valid_time,
        } => document::bulk_dml(
            database_id,
            collection,
            filters,
            *is_update,
            updates,
            document::BulkDmlExtras {
                resolved_sum_targets,
                returning: ReturningFields {
                    returning: decode_returning(returning)?,
                    rls_filters,
                },
                declared_primary_key: declared_primary_key.clone(),
                valid_time: *valid_time,
            },
        ),
        ReplicatedWrite::ApplyBalanceDelta {
            collection,
            document_id,
            surrogate,
            column,
            delta,
            join_column,
            join_value,
            declared_primary_key,
        } => document::apply_balance_delta(
            database_id,
            BalanceDeltaFields {
                collection,
                document_id,
                surrogate: *surrogate,
                column,
                delta,
                join_column,
                join_value,
                declared_primary_key: declared_primary_key.as_deref(),
            },
        ),
        ReplicatedWrite::DocumentResolvedWrite {
            mutations,
            response_payload,
        } => super::document_resolved::resolved_write(database_id, mutations, response_payload),
        ReplicatedWrite::MergeApply {
            target_collection,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            clauses,
            returning,
            resolved_inserts,
            resolved_insert_identities,
            source_rows,
            rls_filters,
            resolved_sum_targets,
            declared_primary_key,
        } => document_join::merge_apply(
            database_id,
            document_join::JoinFields {
                target_collection,
                source,
                source_alias,
                target_join_col,
                source_join_col,
                source_rows,
                resolved_sum_targets,
                declared_primary_key: declared_primary_key.clone(),
            },
            document_join::MergeFields {
                clauses,
                resolved_inserts,
                resolved_insert_identities,
            },
            ReturningFields {
                returning: decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::UpdateFromJoinApply {
            target_collection,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            updates,
            target_filters,
            returning,
            source_rows,
            rls_filters,
            resolved_sum_targets,
            declared_primary_key,
        } => document_join::update_from_join_apply(
            database_id,
            document_join::JoinFields {
                target_collection,
                source,
                source_alias,
                target_join_col,
                source_join_col,
                source_rows,
                resolved_sum_targets,
                declared_primary_key: declared_primary_key.clone(),
            },
            updates,
            target_filters,
            ReturningFields {
                returning: decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::DocIndexBuild {
            collection,
            path,
            is_array,
            unique,
            case_insensitive,
            predicate,
            owner,
            fence,
        } => document_index::index_build(
            database_id,
            document_index::IndexBuildFields {
                collection,
                path,
                is_array: *is_array,
                unique: *unique,
                case_insensitive: *case_insensitive,
                predicate: predicate.as_deref(),
                owner,
                fence: *fence,
            },
        ),
        ReplicatedWrite::DocIndexRetire {
            collection,
            field,
            owner,
            fence,
        } => document_index::index_retire(database_id, collection, field, owner, *fence),
        _ => Err(crate::Error::Internal {
            detail: "entry_document::decode_arm called with a non-Document ReplicatedWrite \
                variant (dispatch bug in decode/entry.rs's grouped Document match arm)"
                .into(),
        }),
    }
}
