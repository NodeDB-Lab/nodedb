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
mod tests {
    use super::*;

    fn stored() -> StoredVectorIndexParams {
        StoredVectorIndexParams {
            database_id: 7,
            tenant_id: 3,
            collection: "documents".to_string(),
            field_name: "embedding".to_string(),
            dim: 384,
            metric: "l2".to_string(),
            m: 32,
            ef_construction: 400,
            index_type: "hnsw_pq".to_string(),
            pq_m: 8,
            ivf_cells: 64,
            ivf_nprobe: 16,
            modification_hlc: nodedb_types::Hlc::ZERO,
        }
    }

    /// Every build parameter the catalog row carries reaches the plan. A field
    /// dropped here is a follower index built with a different shape than the
    /// node that ran the statement.
    #[test]
    fn set_params_plan_carries_every_stored_parameter() {
        let entry = stored();
        let PhysicalPlan::Vector(VectorOp::SetParams {
            collection,
            field_name,
            dim,
            m,
            ef_construction,
            metric,
            index_type,
            pq_m,
            ivf_cells,
            ivf_nprobe,
        }) = set_params_plan(&entry)
        else {
            panic!("set_params_plan must build a VectorOp::SetParams");
        };
        assert_eq!(collection.as_str(), "7/documents");
        assert_eq!(field_name, "embedding");
        assert_eq!(dim, 384);
        assert_eq!(m, 32);
        assert_eq!(ef_construction, 400);
        assert_eq!(metric, "l2");
        assert_eq!(index_type, "hnsw_pq");
        assert_eq!(pq_m, 8);
        assert_eq!(ivf_cells, 64);
        assert_eq!(ivf_nprobe, 16);
    }

    /// The reshape plan carries the committed HNSW shape, with `m0` at the
    /// `2 * m` ratio every other install path applies. A core reshaped to a
    /// different ratio diverges from one that seeds from the same row at boot.
    #[test]
    fn rebuild_plan_carries_the_committed_hnsw_shape() {
        let entry = stored();
        let PhysicalPlan::Vector(VectorOp::Rebuild {
            collection,
            field_name,
            m,
            m0,
            ef_construction,
        }) = rebuild_plan(&entry)
        else {
            panic!("rebuild_plan must build a VectorOp::Rebuild");
        };
        assert_eq!(collection.as_str(), "7/documents");
        assert_eq!(field_name, "embedding");
        assert_eq!(m, 32);
        assert_eq!(m0, 64);
        assert_eq!(ef_construction, 400);
    }

    /// The drop plan targets the same `(database, collection, field)` the
    /// create plan installed, so it removes what the create built.
    #[test]
    fn drop_index_plan_targets_the_created_index() {
        let entry = stored();
        let PhysicalPlan::Vector(VectorOp::DropIndex {
            collection,
            field_name,
        }) = drop_index_plan(entry.database_id, &entry.collection, &entry.field_name)
        else {
            panic!("drop_index_plan must build a VectorOp::DropIndex");
        };
        assert_eq!(collection.as_str(), "7/documents");
        assert_eq!(field_name, "embedding");
    }

    /// An unnamed vector field keys on the empty string, matching
    /// `CoreLoop::vector_index_key`'s default-field slot.
    #[test]
    fn an_unnamed_field_keeps_the_empty_field_slot() {
        let PhysicalPlan::Vector(VectorOp::DropIndex { field_name, .. }) =
            drop_index_plan(DatabaseId::DEFAULT.as_u64(), "documents", "")
        else {
            panic!("drop_index_plan must build a VectorOp::DropIndex");
        };
        assert!(field_name.is_empty());
    }
}
