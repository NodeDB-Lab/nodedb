// SPDX-License-Identifier: BUSL-1.1

//! Classify a `DocumentOp` into an optional `ReplicatedWrite`.
//!
//! Exhaustive over `DocumentOp` (not a catch-all): a new variant is a compile
//! error here, so no future document write is silently left un-replicated.

#![deny(clippy::wildcard_enum_match_arm)]

use super::super::types::{BalanceDeltaFields, ReplicatedWrite};
use super::document;
use super::document::{SumFields, WirePut, WireReturning};
use super::document_join;
use super::document_join::{JoinFields, MergeFields};
use super::entry::encode_returning;
use nodedb_physical::physical_plan::DocumentOp;

/// Encode a `DocumentOp` write variant into its `ReplicatedWrite` wire shape,
/// or `None` when the op is not a single-shard replicated write.
pub(super) fn document_write(op: &DocumentOp) -> Option<ReplicatedWrite> {
    Some(match op {
        DocumentOp::PointPut {
            collection,
            document_id,
            value,
            surrogate,
            // Decode re-derives this from `document_id.as_bytes()`, same value.
            pk_bytes: _,
            returning,
            rls_filters,
            rls_write_check,
            // Resolved at plan time and copied onto the record: the applier can't
            // resolve the target row's identity itself — see `document`'s module doc.
            resolved_sum_targets,
            valid_time,
            expected_version,
        } => document::point_put(
            collection.as_str(),
            document_id,
            document::PutBody {
                value,
                valid_time: *valid_time,
                expected_version: *expected_version,
            },
            surrogate.as_u32(),
            resolved_sum_targets,
            WirePut {
                returning: WireReturning {
                    returning: encode_returning(returning),
                    rls_filters,
                },
                rls_write_check,
            },
        ),
        DocumentOp::PointInsert {
            collection,
            document_id,
            value,
            if_absent,
            surrogate,
            returning,
            rls_filters,
            rls_write_check,
            // See `PointPut`.
            resolved_sum_targets,
            deferred_sum_targets,
            valid_time,
        } => document::point_insert(
            collection.as_str(),
            document_id,
            value,
            document::InsertIntent {
                if_absent: *if_absent,
                valid_time: *valid_time,
            },
            surrogate.as_u32(),
            SumFields {
                resolved: resolved_sum_targets,
                deferred: deferred_sum_targets,
            },
            WirePut {
                returning: WireReturning {
                    returning: encode_returning(returning),
                    rls_filters,
                },
                rls_write_check,
            },
        ),
        DocumentOp::PointDelete {
            collection,
            document_id,
            surrogate,
            // Decode re-derives this from `document_id.as_bytes()`, same value.
            pk_bytes: _,
            returning,
            rls_filters,
            // A follower has no writing identity; decode stamps `already_decided_elsewhere()`.
            rls_write_check: _,
            // See `PointPut`.
            resolved_sum_targets,
        } => document::point_delete(
            collection.as_str(),
            document_id,
            surrogate.map(|s| s.as_u32()),
            resolved_sum_targets,
            encode_returning(returning),
            rls_filters,
        ),
        DocumentOp::PointUpdate {
            collection,
            document_id,
            surrogate,
            // Decode re-derives this from `document_id.as_bytes()`, same value.
            pk_bytes: _,
            updates,
            returning,
            rls_filters,
            // A follower has no writing identity; decode stamps `already_decided_elsewhere()`.
            rls_write_check: _,
            // See `PointPut`.
            resolved_sum_targets,
            // Carried on the record so an applier can enforce NOT NULL on the
            // computed post-image — see `decode/document.rs`.
            declared_primary_key,
            valid_time,
        } => document::point_update(
            collection.as_str(),
            document_id,
            document::UpdateFields {
                updates,
                valid_time: *valid_time,
            },
            surrogate.map(|s| s.as_u32()),
            resolved_sum_targets,
            WireReturning {
                returning: encode_returning(returning),
                rls_filters,
            },
            declared_primary_key.as_deref(),
        ),
        DocumentOp::Upsert {
            collection,
            document_id,
            value,
            on_conflict_updates,
            surrogate,
            // Leader already decided this row; the record carries the row, not the policy.
            rls_write_check: _,
            returning,
            rls_filters,
            // See `PointPut`.
            resolved_sum_targets,
            valid_time,
            on_conflict_valid_time,
        } => document::upsert(
            collection.as_str(),
            document_id,
            value,
            document::UpsertConflict {
                on_conflict_updates,
                valid_time: *valid_time,
                on_conflict_valid_time: *on_conflict_valid_time,
            },
            surrogate.as_u32(),
            resolved_sum_targets,
            WireReturning {
                returning: encode_returning(returning),
                rls_filters,
            },
        ),
        DocumentOp::BatchUpsert {
            collection,
            documents,
            surrogates,
            on_conflict_updates,
            // Leader already decided every row; the record carries the rows.
            rls_write_check: _,
            returning,
            rls_filters,
            // See `PointPut`.
            resolved_sum_targets,
            valid_times,
            on_conflict_valid_time,
        } => document::batch_upsert(
            collection.as_str(),
            document::PageRows {
                documents,
                surrogates,
                valid_times,
            },
            on_conflict_updates,
            *on_conflict_valid_time,
            resolved_sum_targets,
            WireReturning {
                returning: encode_returning(returning),
                rls_filters,
            },
        ),
        DocumentOp::BulkDelete {
            collection,
            filters,
            returning,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters,
            // Leader already decided every matched row; the record carries the predicate.
            rls_write_check: _,
            // See `PointPut`. Matches are re-derived by every replica; target identity is not.
            resolved_sum_targets,
            // Carried on the record so a staged replay keys each removed row
            // by its identity — see `decode/document.rs`.
            declared_primary_key,
            // Every replica re-derives the matches over its current state, so
            // only a current-state match replicates as a predicate.
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        } => document::bulk_delete(
            collection.as_str(),
            filters,
            resolved_sum_targets,
            encode_returning(returning),
            rls_filters,
            declared_primary_key.as_deref(),
        ),
        DocumentOp::BulkUpdate {
            collection,
            filters,
            updates,
            returning,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters,
            // See `BulkDelete`.
            rls_write_check: _,
            // See `BulkDelete`.
            resolved_sum_targets,
            // Carried on the record so an applier can enforce NOT NULL on the
            // computed post-image — see `decode/document.rs`.
            declared_primary_key,
            // See `BulkDelete`.
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_time,
        } => document::bulk_update(
            collection.as_str(),
            filters,
            document::UpdateFields {
                updates,
                valid_time: *valid_time,
            },
            resolved_sum_targets,
            encode_returning(returning),
            rls_filters,
            declared_primary_key.as_deref(),
        ),
        DocumentOp::BatchInsert {
            collection,
            documents,
            if_absent,
            surrogates,
            returning,
            rls_filters,
            rls_write_check,
            // See `PointPut`.
            resolved_sum_targets,
            deferred_sum_targets,
            valid_times,
        } => document::batch_insert(
            collection.as_str(),
            document::BatchRows {
                documents,
                surrogates,
                if_absent: *if_absent,
                valid_times,
            },
            resolved_sum_targets,
            deferred_sum_targets,
            WirePut {
                returning: WireReturning {
                    returning: encode_returning(returning),
                    rls_filters,
                },
                rls_write_check,
            },
        ),

        // The resolved apply pass of an autocommit MERGE: the orchestrator
        // shipped the source rows, pre-assigned the NOT-MATCHED surrogates
        // and decided the write policy over the resolved arms, so every
        // replica re-derives the same classification in Raft order.
        DocumentOp::Merge {
            target_collection,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            clauses,
            returning,
            resolved_inserts: Some(resolved_inserts),
            resolved_insert_identities,
            source_rows: Some(source_rows),
            rls_filters,
            rls_write_check: _,
            resolved_sum_targets,
            declared_primary_key,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        } => document_join::merge_apply(
            JoinFields {
                target_collection: target_collection.as_str(),
                source,
                source_alias,
                target_join_col,
                source_join_col,
                source_rows,
                resolved_sum_targets,
                declared_primary_key: declared_primary_key.as_deref(),
            },
            MergeFields {
                clauses,
                resolved_inserts,
                resolved_insert_identities,
            },
            WireReturning {
                returning: encode_returning(returning),
                rls_filters,
            },
        ),
        // The resolved apply pass of an autocommit `UPDATE ... FROM`: the join
        // map builds from the shipped rows on every replica.
        DocumentOp::UpdateFromJoin {
            target_collection,
            source,
            source_alias,
            target_join_col,
            source_join_col,
            updates,
            target_filters,
            returning,
            source_rows: Some(source_rows),
            rls_filters,
            rls_write_check: _,
            resolved_sum_targets,
            declared_primary_key,
            target_system_time: nodedb_types::SystemTimeScope::Current,
        } => document_join::update_from_join_apply(
            JoinFields {
                target_collection: target_collection.as_str(),
                source,
                source_alias,
                target_join_col,
                source_join_col,
                source_rows,
                resolved_sum_targets,
                declared_primary_key: declared_primary_key.as_deref(),
            },
            updates,
            target_filters,
            WireReturning {
                returning: encode_returning(returning),
                rls_filters,
            },
        ),
        // The unresolved shape every Control-Plane entry point intercepts:
        // its orchestrator resolves it, then proposes the resolved shape above
        // (an `INSERT ... SELECT` proposes `BatchInsert` pages).
        DocumentOp::InsertSelect { .. }
        | DocumentOp::Merge {
            resolved_inserts: None,
            ..
        }
        | DocumentOp::Merge {
            source_rows: None, ..
        }
        | DocumentOp::UpdateFromJoin {
            source_rows: None, ..
        } => return None,
        // A join matching at a transaction snapshot stages in its block and
        // never proposes as a join.
        DocumentOp::Merge { .. } | DocumentOp::UpdateFromJoin { .. } => return None,
        DocumentOp::Truncate {
            collection,
            restart_identity,
            // See `PointPut`.
            resolved_sum_targets,
            declared_primary_key,
        } => document::truncate(
            collection.as_str(),
            *restart_identity,
            resolved_sum_targets,
            declared_primary_key.as_deref(),
        ),
        // OLLP-prepared bulk plans route via the cross-shard Calvin path, not
        // single-shard Raft proposal. A plan matching at a transaction
        // snapshot stages in its block and never proposes as a predicate.
        DocumentOp::BulkDelete { .. } | DocumentOp::BulkUpdate { .. } => return None,

        // Verdict is already on the plan (`RlsWriteCheck::DecidedEarlierInRequest`),
        // so nothing to re-decide here.
        DocumentOp::ResolvedWrite {
            mutations,
            response_payload,
            // Decode stamps `decided_earlier_in_request()`.
            rls_write_check: _,
        } => document::resolved_write(mutations, response_payload),

        DocumentOp::ApplyBalanceDelta {
            collection,
            document_id,
            surrogate,
            column,
            delta,
            join_column,
            join_value,
            declared_primary_key,
        } => document::apply_balance_delta(BalanceDeltaFields {
            collection: collection.as_str(),
            document_id,
            surrogate: surrogate.as_u32(),
            column,
            delta,
            join_column,
            join_value,
            declared_primary_key: declared_primary_key.as_deref(),
        }),

        // A secondary index's entries derive from the rows every replica
        // holds, so each replica builds or purges them at the same log
        // position.
        DocumentOp::BackfillIndex {
            collection,
            path,
            is_array,
            unique,
            case_insensitive,
            predicate,
            owner,
            fence,
        } => ReplicatedWrite::DocIndexBuild {
            collection: collection.as_str().to_owned(),
            path: path.clone(),
            is_array: *is_array,
            unique: *unique,
            case_insensitive: *case_insensitive,
            predicate: predicate.clone(),
            owner: owner.clone(),
            fence: *fence,
        },
        DocumentOp::DropIndex {
            collection,
            field,
            owner,
            fence,
        } => ReplicatedWrite::DocIndexRetire {
            collection: collection.as_str().to_owned(),
            field: field.clone(),
            owner: owner.clone(),
            fence: *fence,
        },

        // Not a write — reads / scans / collection config / system ops.
        DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_) => return None,
    })
}
