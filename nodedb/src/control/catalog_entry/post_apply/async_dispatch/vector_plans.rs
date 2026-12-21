// SPDX-License-Identifier: BUSL-1.1

//! The physical plans a vector-index catalog entry installs.

use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::VectorOp;
use nodedb_types::StoredVectorIndexParams;

/// Build the `SetParams` plan the boot seed and the CREATE handler both
/// reproduce, so runtime and restart install identical parameters.
pub(super) fn set_params_plan(entry: &StoredVectorIndexParams) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::SetParams {
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::new(entry.database_id),
            &entry.collection,
        ),
        field_name: entry.field_name.clone(),
        dim: entry.dim,
        m: entry.m,
        ef_construction: entry.ef_construction,
        metric: entry.metric.clone(),
        index_type: entry.index_type.clone(),
        pq_m: entry.pq_m,
        ivf_cells: entry.ivf_cells,
        ivf_nprobe: entry.ivf_nprobe,
    })
}

/// Build the in-place reshape plan for a core whose index already
/// materialized, so it converges on the same graph shape a fresh core builds
/// from `SetParams`.
///
/// `m0` is derived as `2 * m`, the ratio every other install path applies.
pub(super) fn rebuild_plan(entry: &StoredVectorIndexParams) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::Rebuild {
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::new(entry.database_id),
            &entry.collection,
        ),
        field_name: entry.field_name.clone(),
        m: entry.m,
        m0: entry.m * 2,
        ef_construction: entry.ef_construction,
    })
}

/// Build the `DropIndex` plan for one index.
pub(super) fn drop_index_plan(
    database_id: u64,
    collection: &str,
    field_name: &str,
) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DropIndex {
        collection: nodedb_types::QualifiedCollection::new(
            DatabaseId::new(database_id),
            collection,
        ),
        field_name: field_name.to_string(),
    })
}

#[cfg(test)]
#[path = "vector_plans_tests.rs"]
mod tests;
