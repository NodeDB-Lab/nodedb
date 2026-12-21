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
}

fn run_purge(e: &mut ArrayEngine, horizon: i64) -> u64 {
    let schema = test_schema();
    let plan = {
        let store = e.store(&test_aid()).unwrap();
        super::super::plan::plan(store, horizon, &schema).unwrap()
    };
    let store = e.store_mut(&test_aid()).unwrap();
    super::execute(store, plan).unwrap()
}

#[test]
fn execute_rewrites_segment_dropping_tiles() {
    // Three versions of one cell in one segment. The two at or below the
    // horizon collapse into a ceiling at the horizon that holds the
    // version a read at the horizon sees. The version above it stays.
    use nodedb_array::query::ceiling::CeilingResult;

    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 4096;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 1, 10, 100, 1);
    put_cell(&mut e, 1, 30, 300, 2);
    put_cell(&mut e, 1, 60, 600, 3);
    e.flush(
        &test_aid(),
        crate::types::replay_stamp::ReplayStamp::through(3),
    )
    .unwrap();

    let horizon = 500;
    let dropped = run_purge(&mut e, horizon);

    assert_eq!(dropped, 2, "both versions at or below the horizon go");
    let store = e.store(&test_aid()).unwrap();
    assert!(!store.manifest().segments.is_empty());
    let at = |sys: i64| match store
        .ceiling_for_coord(&[CoordValue::Int64(1)], sys, None)
        .unwrap()
    {
        CeilingResult::Live(p) => p.attrs,
        other => panic!("expected a live cell at {sys}: {other:?}"),
    };
    assert_eq!(
        at(horizon),
        vec![CellValue::Int64(30)],
        "visible at horizon"
    );
    assert_eq!(at(599), vec![CellValue::Int64(30)]);
    assert_eq!(at(600), vec![CellValue::Int64(60)]);
}

#[test]
fn execute_keeps_a_version_whose_successor_is_above_the_horizon() {
    // The only version at or below the horizon is the one a read at the
    // horizon sees: nothing goes.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 4096;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 1, 10, 100, 1);
    put_cell(&mut e, 1, 60, 600, 2);
    e.flush(
        &test_aid(),
        crate::types::replay_stamp::ReplayStamp::through(2),
    )
    .unwrap();
    assert_eq!(run_purge(&mut e, 500), 0);
}

#[test]
fn execute_removes_a_cell_whose_tombstone_is_at_or_below_the_horizon() {
    use nodedb_array::query::ceiling::CeilingResult;

    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 4096;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 4, 40, 100, 1);
    e.delete_cells(
        &test_aid(),
        0,
        vec![crate::engine::array::wal::ArrayDeleteCell {
            coord: vec![CoordValue::Int64(4)],
            system_from_ms: 200,
            erasure: false,
        }],
        2,
    )
    .unwrap();
    e.flush(
        &test_aid(),
        crate::types::replay_stamp::ReplayStamp::through(2),
    )
    .unwrap();
    assert_eq!(run_purge(&mut e, 500), 2);
    let store = e.store(&test_aid()).unwrap();
    assert!(matches!(
        store
            .ceiling_for_coord(&[CoordValue::Int64(4)], i64::MAX, None)
            .unwrap(),
        CeilingResult::NotFound
    ));
}

#[test]
fn execute_removes_segment_when_all_tiles_dropped() {
    // Live cell then GdprErased in same segment, both outside horizon.
    // GdprErased newest version → ceiling is empty → segment removed.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 4096;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 2, 20, 100, 1);
    e.gdpr_erase_cell(&test_aid(), 0, vec![CoordValue::Int64(2)], 200, 2)
        .unwrap();
    e.flush(
        &test_aid(),
        crate::types::replay_stamp::ReplayStamp::through(3),
    )
    .unwrap();

    let dropped = run_purge(&mut e, 500);

    assert_eq!(dropped, 2, "both tiles dropped (live + erased)");
    let m = e.store(&test_aid()).unwrap().manifest();
    assert!(
        m.segments.is_empty(),
        "segment must be removed when fully empty after purge"
    );
}

#[test]
fn execute_idempotent_when_replan_after_partial() {
    // First purge run collapses the two versions at or below the
    // horizon. The second run finds only the ceiling there: nothing to
    // drop.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 4096;
    let mut e = ArrayEngine::new(cfg).unwrap();
    let schema = test_schema();
    e.open_array(test_aid(), schema.clone(), 0x1).unwrap();
    put_cell(&mut e, 3, 30, 100, 1);
    put_cell(&mut e, 3, 33, 300, 2);
    put_cell(&mut e, 3, 35, 700, 3);
    e.flush(
        &test_aid(),
        crate::types::replay_stamp::ReplayStamp::through(3),
    )
    .unwrap();

    let horizon = 500;
    let d1 = run_purge(&mut e, horizon);
    assert_eq!(d1, 2);

    let d2 = run_purge(&mut e, horizon);
    assert_eq!(d2, 0, "second purge run must drop nothing");
}
