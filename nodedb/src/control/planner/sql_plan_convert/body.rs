// SPDX-License-Identifier: BUSL-1.1

//! Derived-table body lowering: one `SqlPlan` body to ONE physical relation,
//! for a post-processor or an input-sourced aggregate.

use nodedb_sql::types::SqlPlan;

use crate::bridge::envelope::PhysicalPlan;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{ExchangeMode, ExchangeOp, QueryOp, SetOpKind};

use super::convert::{ConvertContext, convert_one};
use super::output_schema::{
    NoCollectionCatalog, SetOpBranch, check_join_sides, check_set_op_arity, check_set_op_names,
    set_op_branch,
};

/// Lower a derived-table body to ONE physical relation for a post-processor
/// or an input-sourced aggregate.
///
/// A set-operation body lowers to a coordinator-resolved `QueryOp::SetOp`
/// whose branches recurse through this function, so nested set operations
/// (`(a UNION b) INTERSECT c`) stay one relation. Every other body lowers
/// through `convert_one` and must yield exactly one task.
///
/// A sharded relation (the body itself, or any set-operation branch) is
/// wrapped in `Exchange{Gather}` so its gather runs exactly once over the
/// full union before the enclosing tail or merge observes it. `SetOp` is
/// coordinator-local, so it is never wrapped itself.
pub(super) fn convert_body_to_single_plan(
    input: &SqlPlan,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<PhysicalPlan> {
    convert_body(input, SetOpReader::Relation, tenant_id, ctx)
}

/// Who reads the rows of a set operation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SetOpReader {
    /// The client: the operation is the statement.
    Client,
    /// A query or a write, which reads the columns of a named relation. The
    /// rows of a join in the branches take their bare names there.
    Relation,
    /// A tail of the operation itself, or another set operation.
    Operation,
}

/// [`convert_body_to_single_plan`] for a set operation that `reader` reads.
pub(super) fn convert_body(
    input: &SqlPlan,
    reader: SetOpReader,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<PhysicalPlan> {
    match input {
        SqlPlan::Union { inputs, distinct } => {
            let op = if *distinct {
                SetOpKind::UnionDistinct
            } else {
                SetOpKind::UnionAll
            };
            let BranchShapes {
                inputs,
                columns,
                computed,
            } = branch_shapes(inputs.iter(), reader, tenant_id, ctx)?;
            Ok(PhysicalPlan::Query(QueryOp::SetOp {
                inputs,
                op,
                columns,
                computed,
            }))
        }
        SqlPlan::Intersect { left, right, all } => {
            let op = if *all {
                SetOpKind::IntersectAll
            } else {
                SetOpKind::Intersect
            };
            convert_binary_set_op(left, right, op, reader, tenant_id, ctx)
        }
        SqlPlan::Except { left, right, all } => {
            let op = if *all {
                SetOpKind::ExceptAll
            } else {
                SetOpKind::Except
            };
            convert_binary_set_op(left, right, op, reader, tenant_id, ctx)
        }
        // Every other body lowers through the ordinary converter. Listed in
        // full so a new `SqlPlan` variant forces a decision here.
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Scan { .. }
        | SqlPlan::PointGet { .. }
        | SqlPlan::DocumentIndexLookup { .. }
        | SqlPlan::RangeScan { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::Join { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesScan { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch { .. }
        | SqlPlan::HybridSearch { .. }
        | SqlPlan::HybridSearchTriple { .. }
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::RecursiveScan { .. }
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::Cte { .. }
        | SqlPlan::Subquery { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::LateralTopK { .. }
        | SqlPlan::LateralLoop { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => {
            let mut tasks = convert_one(input, tenant_id, ctx)?;
            let plan = match (tasks.len(), tasks.pop()) {
                (1, Some(task)) => task.plan,
                (n, _) => {
                    return Err(crate::Error::PlanError {
                        detail: format!(
                            "derived-table body lowers to {n} physical tasks; the body must \
                             produce a single relation"
                        ),
                    });
                }
            };
            Ok(gather_if_sharded(plan))
        }
    }
}

/// Lower the two sides of `INTERSECT` / `EXCEPT` to a two-branch `SetOp`.
fn convert_binary_set_op(
    left: &SqlPlan,
    right: &SqlPlan,
    op: SetOpKind,
    reader: SetOpReader,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<PhysicalPlan> {
    let BranchShapes {
        inputs,
        columns,
        computed,
    } = branch_shapes([left, right], reader, tenant_id, ctx)?;
    Ok(PhysicalPlan::Query(QueryOp::SetOp {
        inputs,
        op,
        columns,
        computed,
    }))
}

/// What a set operation reads from each of its branches, in branch order.
struct BranchShapes {
    /// Each branch lowered to one relation.
    inputs: Vec<PhysicalPlan>,
    /// Each branch's column positions.
    columns: Vec<Vec<String>>,
    /// Each branch's Control-Plane computed columns, as msgpack
    /// `Vec<ComputedColumn>`. Empty for a branch with none.
    computed: Vec<Vec<u8>>,
}

/// The stored catalog, read through the converter's credentials. `None` for a
/// converter that holds none.
pub(super) fn stored_catalog(
    ctx: &ConvertContext,
) -> Option<crate::control::planner::catalog_adapter::OriginCatalog> {
    ctx.credentials.as_ref().map(|credentials| {
        crate::control::planner::catalog_adapter::OriginCatalog::new(
            std::sync::Arc::clone(credentials),
            ctx.array_catalog.clone().unwrap_or_default(),
            ctx.tenant_id.as_u64(),
            ctx.database_id,
            ctx.retention_registry.clone(),
        )
        .describing()
    })
}

/// Each branch lowered to one relation, with its column positions and
/// Control-Plane computed columns, in branch order. Branches whose declared column counts differ are refused
/// with SQL's arity error.
///
/// A `*` expands against the stored catalog, read through the converter's
/// credentials, so a strict, columnar or timeseries `*` compares by its
/// declared order. A converter with no credentials reads no catalog, and a
/// `*` it sees is schemaless.
///
/// Each branch's computed columns evaluate over that branch's rows. The
/// statement's output schema announces only the first branch's, so the
/// response shaper cannot evaluate them for the other branches.
fn branch_shapes<'a>(
    branches: impl IntoIterator<Item = &'a SqlPlan>,
    reader: SetOpReader,
    tenant_id: TenantId,
    ctx: &ConvertContext,
) -> crate::Result<BranchShapes> {
    let map = |error| crate::control::planner::plan_error_map::map_plan_error(error, tenant_id);
    let stored = stored_catalog(ctx);
    let catalog: &dyn nodedb_sql::catalog::SqlCatalog = match &stored {
        Some(catalog) => catalog,
        None => &NoCollectionCatalog,
    };
    let mut inputs = Vec::new();
    let mut columns = Vec::new();
    let mut named = Vec::new();
    let mut computed = Vec::new();
    let mut sides = Vec::new();
    for branch in branches {
        let SetOpBranch {
            plan,
            columns: positions,
            beside_star,
            computed: evaluated,
            join_sides,
        } = set_op_branch(branch, catalog, ctx.database_id).map_err(map)?;
        inputs.push(convert_body(&plan, SetOpReader::Operation, tenant_id, ctx)?);
        columns.push(positions);
        named.push(beside_star);
        sides.push(join_sides);
        let branch_computed = evaluated
            .into_iter()
            .map(|column| crate::bridge::expr_eval::ComputedColumn {
                alias: column.alias,
                expr: column.expr,
            })
            .collect::<Vec<_>>();
        computed.push(if branch_computed.is_empty() {
            Vec::new()
        } else {
            zerompk::to_msgpack_vec(&branch_computed).map_err(|e| crate::Error::Internal {
                detail: format!("serialize set-operation computed columns: {e}"),
            })?
        });
    }
    check_join_sides(&sides, reader == SetOpReader::Operation).map_err(map)?;
    check_set_op_arity(&columns).map_err(map)?;
    check_set_op_names(&named, &columns).map_err(map)?;
    Ok(BranchShapes {
        inputs,
        columns,
        computed,
    })
}

/// Wrap a sharded relation in `Exchange{Gather}` so its gather runs exactly
/// once over the full union. The enclosing node is coordinator-local, so the
/// top-level `convert()` wrap loop does not gather it.
pub(super) fn gather_if_sharded(plan: PhysicalPlan) -> PhysicalPlan {
    if !plan.is_sharded_source() {
        return plan;
    }
    let as_aggregate = matches!(
        &plan,
        PhysicalPlan::Query(QueryOp::Aggregate { .. })
            | PhysicalPlan::Query(QueryOp::PartialAggregate { .. })
    );
    PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(plan),
        mode: ExchangeMode::Gather { as_aggregate },
    }))
}

#[cfg(test)]
#[path = "body_tests.rs"]
mod tests;
