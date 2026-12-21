// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for document-engine operations.

use nodedb_physical::physical_plan::document::MergeActionOp;
use nodedb_physical::physical_plan::{DocumentOp, DocumentResolvedMutation, RowSource};

use super::context::{PermCtx, PermTreeLevel};

/// Exhaustive over [`DocumentOp`] so a new document operation forces a
/// decision between filtering, refusing, and no-op.
pub(super) fn apply_document(ctx: &PermCtx<'_>, op: &mut DocumentOp) -> crate::Result<()> {
    match op {
        // Filter: subtree filters land in `rls_filters` and run fail-closed
        // before user WHERE predicates.
        DocumentOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: fetched bodies run `rls_filters` fail-closed before `filters`.
        DocumentOp::IndexedFetch {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter: no pushdown slot, so the handler evaluates post-fetch.
        // A row outside the subtree reads back as absent.
        DocumentOp::PointGet {
            collection,
            rls_filters,
            ..
        }
        | DocumentOp::RangeScan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: returns index entries rather than rows, so there is no
        // resource column to evaluate the subtree filter against.
        DocumentOp::IndexLookup { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the lookup returns index entries, not row bodies, so the subtree filter has nothing \
             to evaluate against",
        ),

        // Refuse: a scalar count spans the whole collection, no column to
        // filter on.
        DocumentOp::EstimateCount { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the estimate is a row count, which the subtree filter cannot be evaluated against",
        ),

        // Refuse: streams raw triples with no filter slot — every body
        // will copy regardless of the tree.
        DocumentOp::MaterializeScan { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the materializing scan streams raw stored bodies through a cursor payload that \
             carries no subtree filter",
        ),

        // Per-row write gate: `resource_column IN accessible` lands in
        // `rls_write_check` so Data Plane evaluates every written row image.
        DocumentOp::PointPut {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::PointInsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchInsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::Upsert {
            collection,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        // Balance delta carries only target surrogate + decimal amount; keep
        // write-level collection authorization.
        DocumentOp::ApplyBalanceDelta { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Write)
        }

        // Write level: `filters` narrows existing rows to the write subtree,
        // and `rls_write_check` guards post-images against changing `resource_column`.
        DocumentOp::BulkUpdate {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Write, filters)
        }

        // Keyed delete evaluates the stored pre-image against `rls_write_check`.
        DocumentOp::PointDelete {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check),

        // Truncate removes every row without reading one, so refuse when a
        // permission tree governs the collection (superusers already bypass).
        DocumentOp::Truncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Delete level: `filters` and `rls_write_check` both narrow to the delete subtree.
        DocumentOp::BulkDelete {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Delete, filters)
        }

        // Target carries no write-check slot and rows come from a deferred read.
        DocumentOp::InsertSelect {
            target_collection,
            source,
            ..
        } => {
            ctx.refuse_if_tree(
                target_collection,
                "the inserted rows are produced by a read resolved after planning, so no row is \
                 checked against the subtree",
            )?;
            apply_row_source(ctx, source)
        }

        // Target narrows via `target_filters` and validates post-images via `rls_write_check`.
        DocumentOp::UpdateFromJoin {
            target_collection,
            source,
            target_filters,
            rls_write_check,
            ..
        } => {
            apply_row_source(ctx, source)?;
            ctx.merge_write_check(target_collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(target_collection, PermTreeLevel::Write, target_filters)
        }

        // Enforce per-row target subtree via `rls_write_check` alongside reading source rows.
        DocumentOp::Merge {
            target_collection,
            source,
            clauses,
            rls_write_check,
            ..
        } => {
            apply_row_source(ctx, source)?;
            let has_delete = clauses
                .iter()
                .any(|clause| matches!(clause.action, MergeActionOp::Delete));
            let has_write = clauses
                .iter()
                .any(|clause| !matches!(clause.action, MergeActionOp::Delete))
                || clauses.is_empty();
            if has_delete && has_write {
                let write_set = ctx.accessible_set(target_collection, PermTreeLevel::Write)?;
                let delete_set = ctx.accessible_set(target_collection, PermTreeLevel::Delete)?;
                match (write_set, delete_set) {
                    (Some(w), Some(d)) if w == d => ctx.merge_write_check(
                        target_collection,
                        PermTreeLevel::Write,
                        rls_write_check,
                    ),
                    (None, None) => Ok(()),
                    _ => ctx.refuse_if_tree(
                        target_collection,
                        "a MERGE combining writes and deletes cannot enforce distinct write and \
                         delete subtrees in one check",
                    ),
                }
            } else if has_delete {
                ctx.merge_write_check(target_collection, PermTreeLevel::Delete, rls_write_check)
            } else {
                ctx.merge_write_check(target_collection, PermTreeLevel::Write, rls_write_check)
            }
        }

        // Recurse: the wrapped op is the intercepted write verbatim.
        DocumentOp::ResolveWrite(inner) => apply_document(ctx, inner),

        // Enforce per-mutation subtree membership on each put body and across
        // the shared `rls_write_check`.
        DocumentOp::ResolvedWrite {
            mutations,
            rls_write_check,
            ..
        } => {
            for mutation in mutations.iter() {
                if let DocumentResolvedMutation::Put {
                    collection,
                    document_id,
                    value,
                    ..
                } = mutation
                {
                    ctx.admit_write_msgpack_image(
                        collection,
                        PermTreeLevel::Write,
                        Some(document_id.as_bytes()),
                        value,
                    )?;
                }
            }
            ctx.merge_resolved_write_check(
                mutations.iter().map(|m| {
                    let level = match m {
                        DocumentResolvedMutation::Put { .. } => PermTreeLevel::Write,
                        DocumentResolvedMutation::Delete { .. } => PermTreeLevel::Delete,
                    };
                    (m.collection(), level)
                }),
                rls_write_check,
            )
        }

        // No-op: DDL describes the collection, authorized separately.
        DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_)
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. } => Ok(()),
    }
}

/// Narrow an orchestrated write's source to the readable subtree: a page
/// source through its filter slot, a query source through its whole plan.
fn apply_row_source(ctx: &PermCtx<'_>, source: &mut RowSource) -> crate::Result<()> {
    match source {
        RowSource::DocumentPages(page) => {
            ctx.filter_into(&page.collection, PermTreeLevel::Read, &mut page.rls_filters)
        }
        RowSource::Query(query) => super::plan::walk(ctx, &mut query.plan),
    }
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
