// SPDX-License-Identifier: BUSL-1.1

//! RLS resolution for the three peer engines sharing the columnar storage
//! core: plain columnar, timeseries, and spatial.

use nodedb_physical::physical_plan::{ColumnarOp, PartitionsAction, SpatialOp, TimeseriesOp};

use super::context::RlsCtx;

/// Exhaustive over [`ColumnarOp`].
pub(super) fn inject_columnar(ctx: &RlsCtx<'_>, op: &mut ColumnarOp) -> crate::Result<()> {
    match op {
        // Inject: the policy occupies the dedicated post-scan slot, applied
        // after block pruning and before rows are returned.
        ColumnarOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Refuse: the clone materializer streams raw `(surrogate, row bytes)`
        // pairs through a cursor payload that carries no row filter.
        ColumnarOp::MaterializeScan { collection, .. } => ctx.refuse_if_policy(
            collection,
            "the materializing scan streams raw stored rows through a cursor payload that carries \
             no row filter",
        ),

        // Plain insert: admit incoming rows upfront so violating pushes fail
        // with a Control-Plane authz refusal, and always ship the predicate so
        // the Data Plane checks replaced rows and conflict merges.
        ColumnarOp::Insert {
            collection,
            payload,
            on_conflict_updates,
            rls_write_check,
            rls_filters,
            ..
        } => {
            if on_conflict_updates.is_empty() {
                ctx.admit_write_batch(collection, payload)?;
            }
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Ship the predicate: the image exists only after the handler scans
        // the row (update's post-image, delete's pre-image). Also ship any
        // read policy so `RETURNING` sees only rows a SELECT can read.
        ColumnarOp::Update {
            collection,
            rls_write_check,
            rls_filters,
            ..
        }
        | ColumnarOp::Delete {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Sync columnar deletes carry session provenance and an un-injected
        // check slot; inject Origin's write policy so the Data Plane checks
        // each target row's pre-image before deletion.
        ColumnarOp::ResolvedDelete {
            collection,
            rls_write_check,
            provenance: Some(_),
            ..
        } => ctx.set_write_check(collection, rls_write_check),

        // No injection: already decided while the writing identity was
        // live; the check slot already carries `DecidedEarlierInRequest`.
        ColumnarOp::ResolvedUpdate { .. }
        | ColumnarOp::ResolvedDelete {
            provenance: None, ..
        }
        | ColumnarOp::ResolveDml { .. } => Ok(()),

        // Refuse: removes every row without reading one, so no image
        // exists to evaluate against. Mirrors `KvOp::Truncate`.
        ColumnarOp::Truncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),
    }
}

/// Exhaustive over [`TimeseriesOp`].
pub(super) fn inject_timeseries(ctx: &RlsCtx<'_>, op: &mut TimeseriesOp) -> crate::Result<()> {
    match op {
        // Inject: the policy is applied after time-range pruning, on the rows
        // the scan actually produced.
        TimeseriesOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Ship the predicate: normalization retypes values, so the
        // submitted body is not the image that gets stored.
        TimeseriesOp::Ingest {
            collection,
            rls_write_check,
            rls_filters,
            ..
        } => {
            ctx.set_write_check(collection, rls_write_check)?;
            ctx.set_post_filters(collection, rls_filters)
        }

        // Recurse: the resolve pass carries the ingest it is about to decide,
        // and that ingest's own slots are the ones the policy fills.
        TimeseriesOp::ResolveIngest(inner) => inject_timeseries(ctx, &mut inner.ingest),

        // Refuse: removes every row without reading one, so no image
        // exists to evaluate against. Mirrors `KvOp::Truncate`.
        TimeseriesOp::Truncate { collection, .. } => ctx.refuse_if_write_policy(
            collection,
            "a truncate removes every row without reading one, so no row image is available",
        ),

        // No-op: a refresh cut changes no row and returns none. Who may
        // refresh is the aggregate's ownership, checked before it is planned.
        TimeseriesOp::RefreshAggregate { .. } => Ok(()),

        // Refuse: a partition listing reports row counts and time ranges over
        // every row, so a read policy cannot be honored. A rewrite changes and
        // returns no row.
        TimeseriesOp::Partitions { collection, action } => match action {
            PartitionsAction::List => ctx.refuse_if_policy(
                collection,
                "a partition listing reports row counts over every row",
            ),
            PartitionsAction::Rewrite => Ok(()),
        },

        // No-op: the coordinator issues this read for a continuous aggregate
        // relation. The aggregate's own read policies join the provider scan
        // that consumes these rows.
        TimeseriesOp::ReadAggregate { .. } => Ok(()),
    }
}

/// Exhaustive over [`SpatialOp`].
pub(super) fn inject_spatial(ctx: &RlsCtx<'_>, op: &mut SpatialOp) -> crate::Result<()> {
    match op {
        // Inject: the policy is applied to the R-tree candidates before they
        // are returned, alongside the query's own attribute filters.
        SpatialOp::Scan {
            collection,
            rls_filters,
            ..
        } => ctx.set_post_filters(collection, rls_filters),

        // Refuse: carries geometry + surrogate, not column values — edge
        // sync, not user SQL, so refusing loses no user-facing write.
        SpatialOp::Insert { collection, .. } | SpatialOp::Delete { collection, .. } => ctx
            .refuse_if_write_policy(
                collection,
                "the R-tree entry carries a geometry and a surrogate rather than the column values \
                 a policy predicate names",
            ),
    }
}

#[cfg(test)]
#[path = "columnar_tests.rs"]
mod tests;
