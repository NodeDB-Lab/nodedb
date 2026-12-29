// SPDX-License-Identifier: BUSL-1.1

//! Lower `SqlPlan::RangeScan` to `DocumentOp::RangeScan` (`#759`).

use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_sql::types::RangeScanPlan;
use nodedb_types::{DatabaseId, SystemTimeScope, TenantId};

use super::super::aggregate::extract_projection_names;
use super::super::filter::serialize_filters;
use super::super::value::sql_value_to_index_text_opt;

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
    // `AsOf(ms)` is a wall-clock timestamp, not a `sys_from` ordinal.
    let sys_cutoff = match plan.temporal.system_time {
        SystemTimeScope::Current | SystemTimeScope::TxnSnapshot { .. } => None,
        SystemTimeScope::Pinned { ordinal, .. } => Some(ordinal),
        SystemTimeScope::AsOf(_) | SystemTimeScope::AllVersions => {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "index range scan on '{}' requires Current or Pinned system time",
                    plan.collection
                ),
            });
        }
    };

    let collection_key = nodedb_types::CollectionKey::from_bare(database_id, &plan.collection);
    let qualified_collection =
        nodedb_types::QualifiedCollection::new(database_id, &plan.collection);
    let lower = match plan.lower.as_ref() {
        Some(v) => Some(
            sql_value_to_index_text_opt(v)
                .ok_or_else(|| crate::Error::PlanError {
                    detail: format!(
                        "index range scan on '{}' received non-indexable lower bound",
                        plan.collection
                    ),
                })?
                .into_bytes(),
        ),
        None => None,
    };
    let upper = match plan.upper.as_ref() {
        Some(v) => Some(
            sql_value_to_index_text_opt(v)
                .ok_or_else(|| crate::Error::PlanError {
                    detail: format!(
                        "index range scan on '{}' received non-indexable upper bound",
                        plan.collection
                    ),
                })?
                .into_bytes(),
        ),
        None => None,
    };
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
