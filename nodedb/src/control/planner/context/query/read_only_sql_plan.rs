// SPDX-License-Identifier: BUSL-1.1

//! Exhaustive write-classification of [`SqlPlan`] for read-only transaction enforcement.
//!
//! Checked before `convert_prefetched` runs so `CREATE ARRAY` / `DROP ARRAY` /
//! `ALTER ARRAY` (which mutate `array_catalog` inside conversion) and write
//! lowering surrogate allocations cannot mutate any state in a `READ ONLY`
//! transaction.

#![deny(clippy::wildcard_enum_match_arm)]

use nodedb_sql::types::SqlPlan;

/// Return the SQL command name if any plan in `plans` mutates database state.
pub(super) fn sql_plan_write_command(plans: &[SqlPlan]) -> Option<&'static str> {
    plans.iter().find_map(plan_write_cmd)
}

fn plan_write_cmd(plan: &SqlPlan) -> Option<&'static str> {
    match plan {
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Scan { .. }
        | SqlPlan::PointGet { .. }
        | SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_)
        | SqlPlan::TimeseriesScan(_)
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue(_)
        | SqlPlan::ArraySlice(_)
        | SqlPlan::ArrayAgg(_)
        | SqlPlan::ArrayElementwise(_)
        | SqlPlan::LateralTopK(_)
        | SqlPlan::LateralLoop(_) => None,

        SqlPlan::Join { left, right, .. }
        | SqlPlan::Intersect { left, right, .. }
        | SqlPlan::Except { left, right, .. } => {
            plan_write_cmd(left).or_else(|| plan_write_cmd(right))
        }
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => plan_write_cmd(input),
        SqlPlan::Union { inputs, .. } => inputs.iter().find_map(plan_write_cmd),
        SqlPlan::Cte(cte) => cte
            .definitions
            .iter()
            .find_map(|(_, def)| plan_write_cmd(def))
            .or_else(|| plan_write_cmd(&cte.outer)),

        SqlPlan::Insert(_) | SqlPlan::KvInsert(_) | SqlPlan::InsertSelect { .. } => Some("INSERT"),
        SqlPlan::Upsert(_) => Some("UPSERT"),
        SqlPlan::VectorPrimaryInsert(_) => Some("INSERT"),
        SqlPlan::Update { .. } | SqlPlan::UpdateFrom { .. } | SqlPlan::VectorPrimaryUpdate(_) => {
            Some("UPDATE")
        }
        SqlPlan::Delete { .. } | SqlPlan::VectorPrimaryDelete(_) => Some("DELETE"),
        SqlPlan::Truncate { .. } | SqlPlan::VectorPrimaryTruncate(_) => Some("TRUNCATE"),
        SqlPlan::Merge(_) => Some("MERGE"),
        SqlPlan::TimeseriesIngest(_) => Some("INSERT"),
        SqlPlan::CreateArray(_) => Some("CREATE ARRAY"),
        SqlPlan::DropArray { .. } => Some("DROP ARRAY"),
        SqlPlan::AlterArray(_) => Some("ALTER ARRAY"),
        SqlPlan::InsertArray(_) => Some("INSERT INTO ARRAY"),
        SqlPlan::DeleteArray(_) => Some("DELETE FROM ARRAY"),
        SqlPlan::ArrayFlush { .. } => Some("ARRAY_FLUSH"),
        SqlPlan::ArrayCompact { .. } => Some("ARRAY_COMPACT"),
        SqlPlan::CreateIndex(_) => Some("CREATE INDEX"),
        SqlPlan::DropIndex(_) => Some("DROP INDEX"),
    }
}
