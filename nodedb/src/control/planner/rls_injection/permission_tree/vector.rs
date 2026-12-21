// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for vector-engine operations.

use nodedb_physical::physical_plan::{VectorOp, VectorResolvedMutation, VectorWriteTargets};

use super::context::{PermCtx, PermTreeLevel};
use super::plan::walk;

/// Exhaustive over [`VectorOp`] so a new vector operation forces a decision
/// between filtering, refusing, and no-op.
pub(super) fn apply_vector(ctx: &PermCtx<'_>, op: &mut VectorOp) -> crate::Result<()> {
    match op {
        // Filter, then recurse: the subtree lands in the post-candidate slot
        // the handler applies after HNSW returns candidates, and the prefilter
        // sub-plan is a full plan in its own right whose rows must be resolved
        // too.
        VectorOp::Search {
            collection,
            rls_filters,
            inline_prefilter_plan,
            ..
        } => {
            ctx.filter_into(collection, PermTreeLevel::Read, rls_filters)?;
            match inline_prefilter_plan {
                Some(child) => walk(ctx, child),
                None => Ok(()),
            }
        }

        // Filter: the fused per-field results are filtered post-candidate.
        VectorOp::MultiSearch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: the subtree lands in `rls_filters`, separate from `filters`.
        VectorOp::SparseSearch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: the search returns scored document identities with no
        // filter slot, so rows outside the caller's subtree will be ranked.
        VectorOp::MultiVectorScoreSearch { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the search returns scored document identities through a response shape that carries \
             no subtree filter",
        ),

        // Refuse: index statistics count every indexed row, including the ones
        // outside the subtree, and a statistics payload carries no resource
        // column to filter on.
        VectorOp::QueryStats { collection, .. } => ctx.refuse_if_tree(
            collection,
            "index statistics are counts over every indexed row, which the subtree filter cannot \
             be evaluated against",
        ),

        // Index-overlay writes carry no full row body; authorize write level.
        VectorOp::Insert { collection, .. }
        | VectorOp::BatchInsert { collection, .. }
        | VectorOp::SparseInsert { collection, .. }
        | VectorOp::MultiVectorInsert { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Write)
        }

        // Vector-primary point inserts carry no `rls_write_check`; verify payload image directly.
        VectorOp::DirectInsert {
            collection,
            pk_bytes,
            payload,
            ..
        }
        | VectorOp::DirectInsertIfAbsent {
            collection,
            pk_bytes,
            payload,
            ..
        } => ctx.admit_write_value_map_image(
            collection,
            PermTreeLevel::Write,
            Some(pk_bytes),
            payload,
        ),

        // Upsert validates the proposed payload and injects the subtree check for
        // existing/conflict rows on the Data Plane.
        VectorOp::DirectUpsert {
            collection,
            pk_bytes,
            payload,
            rls_write_check,
            ..
        } => {
            ctx.admit_write_value_map_image(
                collection,
                PermTreeLevel::Write,
                Some(pk_bytes),
                payload,
            )?;
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)
        }

        VectorOp::DirectBatchWrite {
            collection,
            rows,
            rls_write_check,
            ..
        } => {
            for row in rows.iter() {
                ctx.admit_write_value_map_image(
                    collection,
                    PermTreeLevel::Write,
                    Some(&row.pk_bytes),
                    &row.payload,
                )?;
            }
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)
        }

        VectorOp::DirectUpdate {
            collection,
            targets,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            if let VectorWriteTargets::Predicate(filters) = targets {
                ctx.filter_into(collection, PermTreeLevel::Write, filters)?;
            }
            Ok(())
        }

        VectorOp::DirectDelete {
            collection,
            targets,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            if let VectorWriteTargets::Predicate(filters) = targets {
                ctx.filter_into(collection, PermTreeLevel::Delete, filters)?;
            }
            Ok(())
        }

        VectorOp::DirectTruncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Index-overlay deletions remove only the index entry for a companion document write.
        VectorOp::Delete { collection, .. }
        | VectorOp::DeleteBySurrogate { collection, .. }
        | VectorOp::SparseDelete { collection, .. }
        | VectorOp::MultiVectorDelete { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Delete)
        }

        // Recurse: the wrapped op is the intercepted write verbatim.
        VectorOp::ResolveDirectWrite(inner) => apply_vector(ctx, inner),

        VectorOp::ResolvedDirectWrite {
            collection,
            mutations,
            rls_write_check,
            ..
        } => {
            for mutation in mutations.iter() {
                match mutation {
                    VectorResolvedMutation::Delete { old_payload, .. } => {
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Delete,
                            None,
                            old_payload,
                        )?;
                    }
                    VectorResolvedMutation::Update {
                        old_payload,
                        merged_payload,
                        ..
                    } => {
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            None,
                            old_payload,
                        )?;
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            None,
                            merged_payload,
                        )?;
                    }
                    VectorResolvedMutation::Upsert {
                        pk_bytes,
                        payload,
                        old_payload,
                        ..
                    } => {
                        if let Some(old) = old_payload.as_deref() {
                            ctx.admit_write_value_map_image(
                                collection,
                                PermTreeLevel::Write,
                                Some(pk_bytes),
                                old,
                            )?;
                        }
                        ctx.admit_write_value_map_image(
                            collection,
                            PermTreeLevel::Write,
                            Some(pk_bytes),
                            payload,
                        )?;
                    }
                }
            }
            let coll_ref: &nodedb_types::QualifiedCollection = collection;
            ctx.merge_resolved_write_check(
                mutations.iter().map(|mutation| {
                    let level = match mutation {
                        VectorResolvedMutation::Update { .. }
                        | VectorResolvedMutation::Upsert { .. } => PermTreeLevel::Write,
                        VectorResolvedMutation::Delete { .. } => PermTreeLevel::Delete,
                    };
                    (coll_ref, level)
                }),
                rls_write_check,
            )
        }

        // No-op: index configuration and index maintenance. They act on the
        // index structure rather than on rows, and are authorized as DDL.
        VectorOp::SetParams { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. } => Ok(()),
    }
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
