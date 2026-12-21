use std::sync::Arc;

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};
use tempfile::TempDir;

use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
use crate::engine::array::wal::ArrayPutCell;
use nodedb_array::types::ArrayId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::{Surrogate, TenantId};

fn test_schema() -> Arc<nodedb_array::schema::ArraySchema> {
    Arc::new(
        ArraySchemaBuilder::new("t")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(1000)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![100])
            .build()
            .unwrap(),
    )
}

fn test_aid() -> ArrayId {
    ArrayId::new(TenantId::new(0), "t")
}

fn put_cell(engine: &mut ArrayEngine, x: i64, v: i64, sys_ms: i64, lsn: u64) {
    engine
        .put_cells(
            &test_aid(),
            0,
            vec![ArrayPutCell {
                coord: vec![CoordValue::Int64(x)],
                attrs: vec![CellValue::Int64(v)],
                surrogate: Surrogate::new(x as u32 + 1),
                system_from_ms: sys_ms,
                valid_from_ms: 0,
                valid_until_ms: i64::MAX,
            }],
            lsn,
        )
        .unwrap();
    // The threshold flush the executor runs after every write.
    if engine.needs_flush(&test_aid()).unwrap() {
        engine
            .flush(
                &test_aid(),
                crate::types::replay_stamp::ReplayStamp::through(lsn),
            )
            .unwrap();
    }
}

#[test]
fn plan_empty_array_returns_empty_plan() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    let store = e.store(&test_aid()).unwrap();
    let plan = super::plan(store, 1000, &schema).unwrap();
    assert!(plan.segment_actions.is_empty());
    assert_eq!(plan.cells_carried_forward, 0);
}

#[test]
fn plan_groups_versions_by_prefix_across_segments() {
    // Two cells at the same hilbert_prefix written at different system_ms →
    // both land in separate segments (flush_cell_threshold = 1). Horizon
    // set above both → both outside, plan must produce one drop action per
    // segment and one ceiling tile.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 1, 10, 100, 1); // sys=100, outside
    put_cell(&mut e, 1, 20, 200, 2); // sys=200, outside
    assert_eq!(e.store(&test_aid()).unwrap().manifest().segments.len(), 2);

    let store = e.store(&test_aid()).unwrap();
    let plan = super::plan(store, 500, &schema).unwrap();

    // Both segments touched, total 2 drops, 1 cell carried forward.
    assert_eq!(plan.segment_actions.len(), 2);
    let total_drops: usize = plan
        .segment_actions
        .iter()
        .map(|a| a.drop_tile_ids.len())
        .sum();
    assert_eq!(total_drops, 2);
    // One ceiling tile emitted on the host segment.
    let total_ceilings: usize = plan
        .segment_actions
        .iter()
        .map(|a| a.emit_ceiling_tiles.len())
        .sum();
    assert_eq!(total_ceilings, 1);
    assert_eq!(plan.cells_carried_forward, 1);
}

#[test]
fn plan_no_droppable_versions_returns_empty() {
    // All versions inside horizon — plan must be empty.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 5, 50, 1000, 1); // sys=1000, inside horizon=500
    put_cell(&mut e, 6, 60, 1100, 2); // sys=1100, inside
    assert_eq!(e.store(&test_aid()).unwrap().manifest().segments.len(), 2);

    let store = e.store(&test_aid()).unwrap();
    let plan = super::plan(store, 500, &schema).unwrap();
    assert!(plan.segment_actions.is_empty());
    assert_eq!(plan.cells_carried_forward, 0);
}

#[test]
fn plan_keeps_newer_flush_on_system_from_tie() {
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 1, 10, 100, 1); // older flush, sys=100
    put_cell(&mut e, 1, 20, 100, 2); // newer flush, sys=100
    assert_eq!(e.store(&test_aid()).unwrap().manifest().segments.len(), 2);

    let store = e.store(&test_aid()).unwrap();
    let plan = super::plan(store, 500, &schema).unwrap();
    let ceiling = plan
        .segment_actions
        .iter()
        .flat_map(|a| &a.emit_ceiling_tiles)
        .next()
        .expect("one ceiling tile");
    let rows = nodedb_array::query::retention::decode_sparse_rows(&ceiling.tile).unwrap();
    assert_eq!(rows.len(), 1);
    let payload = rows[0].payload.as_ref().expect("live payload");
    assert_eq!(
        payload.attrs,
        vec![CellValue::Int64(20)],
        "newer flush must win on system_from_ms tie"
    );
}
