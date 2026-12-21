// SPDX-License-Identifier: BUSL-1.1

//! Permission-tree resolution for the three peer engines sharing the columnar
//! storage core: plain columnar, timeseries, and spatial.

use nodedb_physical::physical_plan::{ColumnarOp, PartitionsAction, SpatialOp, TimeseriesOp};

use super::context::{PermCtx, PermTreeLevel};

/// Exhaustive over [`ColumnarOp`].
pub(super) fn apply_columnar(ctx: &PermCtx<'_>, op: &mut ColumnarOp) -> crate::Result<()> {
    match op {
        // Filter: the subtree occupies the dedicated post-scan slot, applied
        // after block pruning and before rows are returned.
        ColumnarOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Refuse: the clone materializer streams raw `(surrogate, row bytes)`
        // pairs through a cursor payload that carries no subtree filter.
        ColumnarOp::MaterializeScan { collection, .. } => ctx.refuse_if_tree(
            collection,
            "the materializing scan streams raw stored rows through a cursor payload that carries \
             no subtree filter",
        ),

        // Enforce per-row subtree membership through `rls_write_check` in Data Plane.
        ColumnarOp::Insert {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        // Write level: `filters` narrows existing rows and `rls_write_check` guards post-images.
        ColumnarOp::Update {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Write, filters)
        }

        // Delete level: `filters` and `rls_write_check` both narrow to the delete subtree.
        ColumnarOp::Delete {
            collection,
            filters,
            rls_write_check,
            ..
        } => {
            ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check)?;
            ctx.filter_into(collection, PermTreeLevel::Delete, filters)
        }

        ColumnarOp::ResolvedUpdate {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        ColumnarOp::ResolvedDelete {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Delete, rls_write_check),

        ColumnarOp::Truncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        ColumnarOp::ResolveDml {
            collection,
            is_update,
            rls_write_check,
            ..
        } => ctx.merge_write_check(
            collection,
            if *is_update {
                PermTreeLevel::Write
            } else {
                PermTreeLevel::Delete
            },
            rls_write_check,
        ),
    }
}

/// Exhaustive over [`TimeseriesOp`].
pub(super) fn apply_timeseries(ctx: &PermCtx<'_>, op: &mut TimeseriesOp) -> crate::Result<()> {
    match op {
        // Filter: the subtree is applied after time-range pruning, on the rows
        // the scan actually produced.
        TimeseriesOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Enforce per-row subtree membership through `rls_write_check` after normalization.
        TimeseriesOp::Ingest {
            collection,
            rls_write_check,
            ..
        } => ctx.merge_write_check(collection, PermTreeLevel::Write, rls_write_check),

        // Recurse: the resolve pass stands in for the ingest it wraps, so it
        // needs the same write level on the same collection.
        TimeseriesOp::ResolveIngest(inner) => apply_timeseries(ctx, &mut inner.ingest),

        TimeseriesOp::Truncate { collection, .. } => ctx.refuse_if_tree(
            collection,
            "a truncate removes every row without reading one, so no row is checked against the subtree",
        ),

        // Read level, blanket: a refresh folds every row of the collection
        // into an aggregate, so there is no predicate to narrow.
        TimeseriesOp::RefreshAggregate { collection, .. } => {
            ctx.authorize(collection, PermTreeLevel::Read)
        }

        // Read level, blanket: a partition listing reports over every row. A
        // rewrite stores every row again, so it needs the write level.
        TimeseriesOp::Partitions { collection, action } => match action {
            PartitionsAction::List => ctx.authorize(collection, PermTreeLevel::Read),
            PartitionsAction::Rewrite => ctx.authorize(collection, PermTreeLevel::Write),
        },

        // No subtree: the coordinator issues this read for a continuous
        // aggregate relation, whose read grant was checked on the aggregate's
        // own name.
        TimeseriesOp::ReadAggregate { .. } => Ok(()),
    }
}

/// Exhaustive over [`SpatialOp`].
pub(super) fn apply_spatial(ctx: &PermCtx<'_>, op: &mut SpatialOp) -> crate::Result<()> {
    match op {
        // Filter: the subtree is applied to the R-tree candidates before they
        // are returned, alongside the query's own attribute filters.
        SpatialOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.filter_into(collection, PermTreeLevel::Read, rls_filters),

        // Filter (write / delete level, blanket): both name the row whose
        // geometry they index or unindex.
        SpatialOp::Insert { collection, .. } => ctx.authorize(collection, PermTreeLevel::Write),
        SpatialOp::Delete { collection, .. } => ctx.authorize(collection, PermTreeLevel::Delete),
    }
}

#[cfg(test)]
#[path = "columnar_tests.rs"]
mod tests;
