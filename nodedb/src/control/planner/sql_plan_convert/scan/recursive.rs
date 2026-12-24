// SPDX-License-Identifier: BUSL-1.1

//! Recursive (CTE-style) scan converters.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_plan::*;
use nodedb_sql::types::RecursiveScanPlan;

use super::super::aggregate::serialize_recursive_columns;
use super::super::filter::{serialize_filters, serialize_join_post_filters};
use super::super::scan_params::RecursiveValueParams;
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub(in crate::control::planner::sql_plan_convert) fn convert_recursive_scan(
    plan: &RecursiveScanPlan,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<Vec<PhysicalTask>> {
    let collection_key = nodedb_types::CollectionKey::from_bare(database_id, &plan.collection);
    let collection = nodedb_types::QualifiedCollection::new(database_id, &plan.collection);
    let vshard = collection_key.vshard();
    let step = RecursiveStep {
        collection_alias: plan.step.collection_alias.clone(),
        working_alias: plan.step.working_alias.clone(),
        filters: serialize_join_post_filters(&plan.step.filters)?,
        base_columns: serialize_recursive_columns(&plan.projection, false)?,
        step_columns: serialize_recursive_columns(&plan.step.projection, true)?,
    };
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id,
        plan: PhysicalPlan::Query(QueryOp::RecursiveScan {
            collection,
            rls_filters: Vec::new(),
            base_filters: serialize_filters(&plan.base_filters)?,
            recursive_filters: serialize_filters(&plan.recursive_filters)?,
            join_link: plan.join_link.clone(),
            max_iterations: plan.max_iterations,
            distinct: plan.distinct,
            limit: plan.limit,
            step,
            input: None,
            system_time: plan.temporal.system_time,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}

pub(in crate::control::planner::sql_plan_convert) fn convert_recursive_value(
    p: RecursiveValueParams<'_>,
) -> crate::Result<Vec<PhysicalTask>> {
    // Value-generating CTEs do not target a specific vShard.  Route to shard 0
    // (the coordinator shard) which executes purely in-memory with no storage access.
    let vshard = VShardId::new(0);
    Ok(vec![PhysicalTask {
        tenant_id: p.tenant_id,
        vshard_id: vshard,
        database_id: p.database_id,
        plan: PhysicalPlan::Query(QueryOp::RecursiveValue {
            cte_name: p.cte_name.into(),
            columns: p.columns.to_vec(),
            init_exprs: p.init_exprs.to_vec(),
            step_exprs: p.step_exprs.to_vec(),
            condition: p.condition.clone(),
            max_depth: *p.max_depth,
            distinct: *p.distinct,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}
