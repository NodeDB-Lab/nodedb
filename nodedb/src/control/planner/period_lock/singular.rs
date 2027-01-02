// SPDX-License-Identifier: BUSL-1.1

//! Period-value extraction for the single-row and batch-body gated shapes:
//! `PointPut` / `PointInsert` / `Upsert` / `PointDelete` / `BatchInsert`.

use nodedb_physical::physical_plan::{DocumentOp, ResolvedSumTarget};

use super::lookup::{
    PeriodLockScope, body_period_key, lookup_period_surrogate, period_key_text_value,
    refuse_closed_targets,
};
use crate::control::planner::materialized_sum::recon::recon_point_row_value;
use crate::control::planner::materialized_sum::{ResolvedTargets, SourceCoercer};
use crate::control::security::catalog::PeriodLockDef;

/// The period value a single-row gated write carries, or `None` when the
/// period column is absent — the same "not gated" outcome `check_period_lock`
/// reaches for a row with no period column. Never called for `BatchInsert`,
/// which resolves through [`resolve_batch_period_values`] instead.
///
/// A body-carrying write (`PointPut`/`PointInsert`/`Upsert`) reads the value
/// off its submitted body after generated-column materialization and declared
/// type coercion. `PointDelete` carries no body, so its value comes off the
/// row it is about to remove.
pub(super) async fn singular_period_value(
    scope: &PeriodLockScope<'_>,
    op: &DocumentOp,
    collection: &str,
    def: &PeriodLockDef,
) -> crate::Result<Option<String>> {
    match op {
        DocumentOp::PointPut { value, .. }
        | DocumentOp::PointInsert { value, .. }
        | DocumentOp::Upsert { value, .. } => {
            let coercer = SourceCoercer::for_collection(
                scope.state,
                scope.tenant_id,
                scope.database_id,
                collection,
            )?;
            let crs = crate::control::crs_context::crs_context_for(scope.state);
            body_period_key(&coercer, value, &def.period_column, &crs)
        }
        DocumentOp::PointDelete {
            document_id,
            surrogate,
            ..
        } => {
            // A key unbound in its database names no row to remove.
            let Some(surrogate) = surrogate else {
                return Ok(None);
            };
            let row = recon_point_row_value(
                scope.state,
                scope.tenant_id,
                scope.database_id,
                scope.read_txn,
                collection,
                document_id,
                *surrogate,
            )
            .await?;
            Ok(row
                .as_ref()
                .and_then(|row| period_key_text_value(row, &def.period_column)))
        }
        // `period_lock_gated_collection` only routes these eight variants
        // here, and the caller handles `BatchInsert`, `PointUpdate`,
        // `BulkUpdate`, and `BulkDelete` before reaching this function —
        // every other variant is unreachable.
        DocumentOp::BatchInsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::PointGet { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::Merge { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::ResolvedWrite { .. }
        | DocumentOp::ApplyBalanceDelta { .. } => Ok(None),
    }
}

/// Resolve every DISTINCT period value across a page of row bodies to its
/// reference row's surrogate, one entry per value — mirroring how the
/// materialized-sum resolution dedupes a page onto one entry per distinct
/// join value — and refuse any period that an earlier statement of this
/// transaction closed.
pub(super) async fn resolve_batch_period_values(
    scope: &PeriodLockScope<'_>,
    collection: &str,
    bodies: &[&[u8]],
    def: &PeriodLockDef,
) -> crate::Result<Vec<ResolvedSumTarget>> {
    let coercer =
        SourceCoercer::for_collection(scope.state, scope.tenant_id, scope.database_id, collection)?;
    let crs = crate::control::crs_context::crs_context_for(scope.state);
    let mut resolved = ResolvedTargets::new();
    for body in bodies {
        let Some(period_key) = body_period_key(&coercer, body, &def.period_column, &crs)? else {
            continue;
        };
        resolved
            .resolve(&def.ref_table, period_key, async |key| {
                lookup_period_surrogate(
                    scope.state,
                    &def.ref_table,
                    key,
                    scope.tenant_id,
                    scope.database_id,
                    scope.trace_id,
                )
                .await
            })
            .await?;
    }
    let targets = resolved.into_vec();
    refuse_closed_targets(scope, collection, def, &targets).await?;
    Ok(targets)
}
