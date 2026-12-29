// SPDX-License-Identifier: BUSL-1.1

//! Lower `SqlPlan::RangeScan` to `DocumentOp::RangeScan` (`#759`).

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_sql::types::RangeScanPlan;
use nodedb_types::{DatabaseId, SystemTimeScope, TenantId};

use super::super::aggregate::extract_projection_names;
use super::super::filter::serialize_filters;
use super::super::value::sql_value_to_index_text;

pub(in crate::control::planner::sql_plan_convert) fn convert_document_index_range(
    plan: &RangeScanPlan,
    tenant_id: TenantId,
    database_id: DatabaseId,
) -> crate::Result<Vec<PhysicalTask>> {
    if !matches!(plan.temporal.valid_time, nodedb_sql::ValidTime::Any) {
        return Err(crate::Error::PlanError {
            detail: format!(
                "index range scan on '{}' cannot answer a valid-time read",
                plan.collection
            ),
        });
    }
    let sys_cutoff = match plan.temporal.system_time {
        SystemTimeScope::Current | SystemTimeScope::TxnSnapshot { .. } => None,
        SystemTimeScope::AsOf(ms) => Some(ms),
        SystemTimeScope::Pinned { ordinal, .. } => Some(ordinal),
        SystemTimeScope::AllVersions => {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "index range scan on '{}' cannot list every version",
                    plan.collection
                ),
            });
        }
    };

    let collection_key = nodedb_types::CollectionKey::from_bare(database_id, &plan.collection);
    let qualified_collection =
        nodedb_types::QualifiedCollection::new(database_id, &plan.collection);
    let lower = plan
        .lower
        .as_ref()
        .map(|v| sql_value_to_index_text(v).into_bytes());
    let upper = plan
        .upper
        .as_ref()
        .map(|v| sql_value_to_index_text(v).into_bytes());
    let filter_bytes = serialize_filters(&plan.filters)?;
    let proj_names = extract_projection_names(&plan.projection, &[]);
    let vshard = collection_key.vshard();

    let physical = PhysicalPlan::Document(DocumentOp::RangeScan {
        collection: qualified_collection,
        field: plan.field.clone(),
        lower,
        upper,
        limit: plan.limit.unwrap_or(usize::MAX),
        rls_filters: Vec::new(),
        with_valid_time: false,
        lower_inclusive: plan.lower_inclusive,
        upper_inclusive: plan.upper_inclusive,
        ascending: plan.ascending,
        codec_encoded: true,
        filters: filter_bytes,
        offset: plan.offset,
        sys_cutoff,
        projection: proj_names,
    });
    Ok(vec![PhysicalTask {
        tenant_id,
        vshard_id: vshard,
        database_id,
        plan: physical,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }])
}
