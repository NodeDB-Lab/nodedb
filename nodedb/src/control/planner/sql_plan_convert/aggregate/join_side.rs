// SPDX-License-Identifier: BUSL-1.1

//! Join-side embedding, collection extraction, and scan-qualifier helpers
//! split out of `spec.rs`.

use nodedb_sql::types::{DocumentIndexLookupPlan, RangeScanPlan, SqlPlan, TimeseriesScanPlan};

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp, QueryOp};

use super::super::convert::{ConvertContext, convert_one, db_qualified};

/// Whether `plan` is a plain current-state user-collection scan with no
/// tail clauses, so a `HashJoin` can scan it directly by collection name.
///
/// A scan carrying `LIMIT`, `OFFSET`, `ORDER BY`, `DISTINCT`, window
/// functions, computed projections, temporal scope, provider source, or a
/// transaction-snapshot read must be converted and embedded as a child plan so
/// those clauses run before the join matches rows.
fn is_plain_by_name_scan(plan: &SqlPlan, ctx: &ConvertContext) -> bool {
    let SqlPlan::Scan {
        projection,
        sort_keys,
        limit,
        offset,
        distinct,
        window_functions,
        temporal,
        ..
    } = plan
    else {
        return false;
    };
    !plan_is_provider(plan)
        && !temporal.is_temporal()
        && !ctx.reads_txn_snapshot
        && limit.is_none()
        && *offset == 0
        && sort_keys.is_empty()
        && !*distinct
        && window_functions.is_empty()
        && !super::plan::has_computed_projection(projection)
}

/// Convert a join-side sub-plan to an optional embedded `PhysicalPlan`.
///
/// Plain `Scan` (current-state, no limit/offset/sort/distinct/windows/computed
/// projections) and `PointGet` sides are handled via `left_collection` /
/// `right_collection` on the parent `HashJoin`, so they return `None` here.
///
/// For any other sub-plan (a bounded/sorted/distinct/windowed/computed scan, a
/// nested join, an aggregate, etc.) we convert it to a physical plan. If the
/// result is a sharded source or collection-homed it is wrapped in
/// `Exchange{Broadcast}` so the coordinator gathers it and embeds it as the
/// inline input. Constant / catalog `ProviderScan` inputs are embedded directly
/// without Exchange.
pub(in crate::control::planner::sql_plan_convert) fn inline_join_side(
    plan: &SqlPlan,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<Option<Box<PhysicalPlan>>> {
    // Catalog scan sides are coordinator-materialized: lower them to a
    // `ProviderScan` embedded as the join input. This keeps a catalog⋈catalog
    // join coordinator-local (see `is_sharded_source`) so it runs once instead
    // of being broadcast to every core (which would duplicate every row N
    // times). The converter (`convert_scan`) already emits the right
    // `ProviderScan{provider: Some(name)}` shape for catalog scans, and that
    // node is not a sharded source, so it is embedded directly without
    // Exchange.
    if matches!(plan, SqlPlan::PointGet { .. }) {
        return Ok(None);
    }
    if is_plain_by_name_scan(plan, ctx) {
        return Ok(None);
    }

    let mut tasks = convert_one(plan, tenant_id, ctx)?;
    if tasks.len() > 1 {
        return Err(crate::Error::PlanError {
            detail: format!(
                "inline join side must produce exactly 1 task, got {}",
                tasks.len()
            ),
        });
    }
    Ok(tasks.pop().map(|t| {
        let p = t.plan;
        // A sharded side, or a side homed on one collection's core (a
        // timeseries or KV scan), is gathered on the coordinator from where
        // its rows live. Embedded bare, it would run on the join's core.
        if p.is_sharded_source() || p.collection().is_some() {
            Box::new(PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
                child: Box::new(p),
                mode: ExchangeMode::Broadcast,
            })))
        } else {
            Box::new(p)
        }
    }))
}

/// Whether a scan-shaped plan reads a provider relation: a system catalog
/// table (pg_class, information_schema.*, _system.*, etc.) or a continuous
/// aggregate. Provider relations are coordinator-materialized, not
/// per-shard. A join answers for its left side, the side that names its
/// routing collection.
fn plan_is_provider(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Scan {
            collection, engine, ..
        }
        | SqlPlan::PointGet {
            collection, engine, ..
        } => super::super::scan::is_provider_relation(collection, engine),
        SqlPlan::Join { left, .. } => plan_is_provider(left),
        _ => false,
    }
}

/// Resolve the `left_collection` / `right_collection` name for a `HashJoin`
/// side. Catalog sides return an EMPTY string: their rows come from the
/// embedded `ProviderScan` input (see `inline_join_side`), and an empty
/// collection name is what `is_sharded_source` and the executor use to
/// recognize a non-per-shard side. Plain user-collection sides return the
/// db-qualified name as before.
pub(in crate::control::planner::sql_plan_convert) fn join_side_collection(
    plan: &SqlPlan,
    ctx: &ConvertContext,
) -> String {
    let database_id = ctx.database_id;
    // An input-sourced join side carries no routing collection; its rows come
    // from `left_input` / `right_input`. Any scan side that `inline_join_side`
    // converts and embeds names no collection here either.
    if matches!(plan, SqlPlan::Scan { .. }) && !is_plain_by_name_scan(plan, ctx) {
        return String::new();
    }
    match extract_collection_name(plan) {
        Some(raw) if !plan_is_provider(plan) => db_qualified(database_id, &raw),
        Some(_) | None => String::new(),
    }
}

/// Routing collection for a scan-shaped input. `None` for an input-sourced
/// (materialized) body.
///
/// A `Join` yields its left side's collection as the routing hint for a join
/// over scans. An `Aggregate` input is a materialized relation, not a scan.
pub(in crate::control::planner::sql_plan_convert) fn extract_collection_name(
    plan: &SqlPlan,
) -> Option<String> {
    match plan {
        SqlPlan::Scan { collection, .. } => Some(collection.clone()),
        SqlPlan::PointGet { collection, .. } => Some(collection.clone()),
        SqlPlan::Join { left, .. } => extract_collection_name(left),
        _ => None,
    }
}

/// The name that qualifies the columns of a scan-shaped join side: its alias,
/// else its collection. `None` for an input-sourced body.
///
/// A side whose rows are embedded in the join has a qualifier too, though
/// [`join_side_collection`] names no routing collection for it.
pub(in crate::control::planner::sql_plan_convert) fn scan_qualifier(
    plan: &SqlPlan,
) -> Option<String> {
    match plan {
        SqlPlan::Scan {
            collection, alias, ..
        }
        | SqlPlan::PointGet {
            collection, alias, ..
        }
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
            collection, alias, ..
        })
        | SqlPlan::RangeScan(RangeScanPlan {
            collection, alias, ..
        })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection, alias, ..
        }) => Some(alias.as_ref().unwrap_or(collection).clone()),
        SqlPlan::Join { left, .. } => scan_qualifier(left),
        _ => None,
    }
}
