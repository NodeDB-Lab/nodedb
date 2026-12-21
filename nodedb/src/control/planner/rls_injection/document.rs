// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for document-engine operations.

use nodedb_physical::physical_plan::DocumentOp;

use super::context::RlsCtx;

/// Exhaustive over [`DocumentOp`] so a new document operation forces a
/// decision between injecting, refusing, and no-op.
pub(super) fn inject_document(ctx: &RlsCtx<'_>, op: &mut DocumentOp) -> crate::Result<()> {
    match op {
        // Inject: policy travels in `rls_filters`, separate from `filters`, so
        // the handler evaluates RLS fail-closed before user WHERE predicates.
        DocumentOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: fetched bodies run `rls_filters` fail-closed before `filters`.
        DocumentOp::IndexedFetch {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject: no pushdown slot, so the handler evaluates post-fetch. An
        // excluded row reads back as absent, not distinguishably denied.
        DocumentOp::PointGet {
            collection,
            rls_filters,
            ..
        }
        | DocumentOp::RangeScan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Inject both: read filter for `RETURNING`, write predicate ships
        // to the Data Plane since the image exists only after the read.
        DocumentOp::PointDelete {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::PointUpdate {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BulkUpdate {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BulkDelete {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            ctx.set_write_check(collection, rls_write_check)
        }

        // Every row returned or written belongs to the TARGET, so the
        // target's policy gates both halves. The source is a read like any
        // SELECT: its own read policy narrows the rows the join sees.
        DocumentOp::UpdateFromJoin {
            target_collection: collection,
            source,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::Merge {
            target_collection: collection,
            source,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_post_filters(collection, rls_filters)?;
            ctx.set_write_check(collection, rls_write_check)?;
            inject_row_source(ctx, source)
        }

        // Refuse: returns index entries rather than rows, so there is no row
        // body to evaluate a policy against.
        DocumentOp::IndexLookup { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the lookup returns index entries, not row bodies, so the row filter has nothing to \
             evaluate against",
        ),

        // Refuse: a scalar count carries no row for the filter to test, and
        // the row set itself (not a column value) is what RLS restricts.
        DocumentOp::EstimateCount { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the estimate is a row count, which the row filter cannot be evaluated against",
        ),

        // Refuse: streams raw triples with no filter slot — every stored
        // body will be copied regardless of policy.
        DocumentOp::MaterializeScan { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the materializing scan streams raw stored bodies through a cursor payload that \
             carries no row filter",
        ),

        // Materialization decides the stored row, so its policy travels to apply.
        DocumentOp::PointPut {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::PointInsert {
            collection,
            rls_filters,
            rls_write_check,
            ..
        }
        | DocumentOp::BatchInsert {
            collection,
            rls_filters,
            rls_write_check,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate: the conflict-merged body doesn't exist until
        // the handler reads the stored row.
        DocumentOp::Upsert {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | DocumentOp::BatchUpsert {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Refuse a target write policy: the rows come from a read resolved
        // after this pass, so the plan carries no image to evaluate. Inject
        // the source's read policy: the copy reads only rows a SELECT by the
        // same identity would return. The target's read policy gates the
        // rows `RETURNING` answers.
        DocumentOp::InsertSelect {
            target_collection,
            source,
            rls_filters,
            ..
        } => {
            ctx.refuse_if_write_policy(
                target_collection,
                "the inserted rows are produced by a read resolved after planning, so the plan \
                 carries no row image",
            )?;
            ctx.set_post_filters(target_collection, rls_filters)?;
            inject_row_source(ctx, source)
        }

        // Refuse: removes every row without reading one, so no image the
        // policy can be evaluated against exists.
        DocumentOp::Truncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),

        // No-op: DDL writes no user row; authorized by the permission check
        // that precedes this pass.
        DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. } => Ok(()),

        // No-op: carries no user identity — its admission was already
        // decided when the SOURCE row it derives from was admitted.
        DocumentOp::ApplyBalanceDelta { .. } => Ok(()),

        // No-op: already decided by the resolve pass; re-injecting will
        // replace a verdict with a predicate no applying node can decide.
        DocumentOp::ResolvedWrite { .. } => Ok(()),

        // Recurse: the wrapped op is the intercepted write verbatim.
        DocumentOp::ResolveWrite(inner) => inject_document(ctx, inner),
    }
}

/// Inject the read policy of an orchestrated write's source: into a page
/// source's `rls_filters` slot, or through the whole query plan, as for any read.
fn inject_row_source(
    ctx: &RlsCtx<'_>,
    source: &mut nodedb_physical::physical_plan::RowSource,
) -> crate::Result<()> {
    match source {
        nodedb_physical::physical_plan::RowSource::DocumentPages(page) => {
            ctx.set_post_filters(&page.collection, &mut page.rls_filters)
        }
        nodedb_physical::physical_plan::RowSource::Query(query) => {
            super::plan::walk(ctx, &mut query.plan)
        }
    }
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
