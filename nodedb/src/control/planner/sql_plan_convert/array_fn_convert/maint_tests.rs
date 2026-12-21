use super::*;
use crate::control::array_catalog::{ArrayCatalog, ArrayCatalogEntry};
use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};

fn make_ctx() -> ConvertContext {
    let schema = ArraySchemaBuilder::new("grid")
        .dim(DimSpec::new(
            "x".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v".to_string(), AttrType::Float64, true))
        .tile_extents(vec![4])
        .build()
        .expect("schema build");
    let handle = ArrayCatalog::handle();
    handle
        .write()
        .expect("lock")
        .register(ArrayCatalogEntry {
            array_id: ArrayId::new(TenantId::new(1), "g"),
            name: "g".into(),
            schema_msgpack: zerompk::to_msgpack_vec(&schema).expect("encode"),
            schema_hash: 7,
            created_at_ms: 0,
            prefix_bits: 6,
            audit_retain_ms: Some(1_000),
            minimum_audit_retain_ms: None,
            modification_hlc: nodedb_types::Hlc::ZERO,
            incarnation: nodedb_types::Hlc::ZERO,
        })
        .expect("register");
    ConvertContext {
        purpose: super::super::super::convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: Some(handle),
        credentials: None,
        surrogate_assigner: crate::control::planner::sql_plan_convert::test_support::test_assigner(
        ),
        bitemporal_retention_registry: None,
        max_vector_dim: 0,
        force_shuffle_join: false,
        shuffle_num_parts: 0,
        force_shuffle_agg: false,
        shuffle_agg_num_parts: 0,
        broadcast_threshold_bytes: 8 * 1024 * 1024,
        shuffle_agg_threshold: 10_000,
        prefetched: Default::default(),
        reads_txn_snapshot: false,
        database_id: crate::types::DatabaseId::DEFAULT,
        tenant_id: crate::types::TenantId::new(0),
    }
}

#[test]
fn a_cluster_flush_fans_out_with_the_array_routing() {
    let ctx = make_ctx();
    let tasks = convert_flush("g", TenantId::new(1), &ctx).expect("convert");
    match &tasks[0].plan {
        PhysicalPlan::ClusterArray(ClusterArrayOp::Flush {
            array_id,
            prefix_bits,
        }) => {
            assert_eq!(array_id.name, "g");
            assert_eq!(*prefix_bits, 6);
        }
        other => panic!("expected ClusterArray Flush, got {other:?}"),
    }
}

#[test]
fn a_cluster_compact_carries_the_retention_window() {
    let ctx = make_ctx();
    let tasks = convert_compact("g", TenantId::new(1), &ctx).expect("convert");
    assert!(matches!(
        &tasks[0].plan,
        PhysicalPlan::ClusterArray(ClusterArrayOp::Compact {
            audit_retain_ms: Some(1_000),
            prefix_bits: 6,
            ..
        })
    ));
}
