use super::*;
use crate::control::array_catalog::ArrayCatalogEntry;
use nodedb_array::schema::{ArraySchema, ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::types_array::ArraySliceAst;

fn make_schema() -> (Vec<u8>, ArraySchema) {
    let schema = ArraySchemaBuilder::new("test_arr")
        .dim(DimSpec::new(
            "x".to_string(),
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(100)),
        ))
        .attr(AttrSpec::new("val".to_string(), AttrType::Float64, true))
        .tile_extents(vec![10])
        .build()
        .expect("schema build");
    let bytes = zerompk::to_msgpack_vec(&schema).expect("encode");
    (bytes, schema)
}

fn make_ctx() -> (
    ConvertContext,
    crate::control::array_catalog::ArrayCatalogHandle,
) {
    use crate::control::array_catalog::ArrayCatalog;
    let handle = ArrayCatalog::handle();
    let (schema_msgpack, _schema) = make_schema();
    let entry = ArrayCatalogEntry {
        array_id: nodedb_array::types::ArrayId::new(TenantId::new(1), "test_arr"),
        name: "test_arr".into(),
        schema_msgpack,
        schema_hash: 0,
        created_at_ms: 0,
        prefix_bits: 8,
        audit_retain_ms: None,
        minimum_audit_retain_ms: None,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
    };
    {
        let mut cat = handle.write().expect("write lock");
        cat.register(entry).expect("register");
    }
    let ctx = ConvertContext {
        purpose: super::super::super::convert::PlanningPurpose::Execute,
        retention_registry: None,
        array_catalog: Some(handle.clone()),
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
    };
    (ctx, handle)
}

fn whole_slice(ctx: &ConvertContext) -> Vec<PhysicalTask> {
    let slice_ast = ArraySliceAst { dim_ranges: vec![] };
    convert_slice(
        ArraySliceVisitArgs {
            name: "test_arr",
            slice: &slice_ast,
            attr_projection: &[],
            limit: Some(100),
            zone: None,
            temporal: &TemporalScope::default(),
            physical: false,
        },
        TenantId::new(1),
        ctx,
    )
    .expect("convert")
}

#[test]
fn a_slice_emits_cluster_array() {
    let (ctx, _handle) = make_ctx();
    let tasks = whole_slice(&ctx);
    assert_eq!(tasks.len(), 1);
    assert!(
        matches!(
            &tasks[0].plan,
            PhysicalPlan::ClusterArray(ClusterArrayOp::Slice { .. })
        ),
        "expected ClusterArray variant, got: {:?}",
        tasks[0].plan
    );
}
