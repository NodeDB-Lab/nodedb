use super::*;
use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
use crate::engine::array::test_support::{aid, put_one, schema};
use nodedb_array::segment::MbrQueryPredicate;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use tempfile::TempDir;

/// A put reports the threshold and leaves the flush to its caller, which
/// alone knows the stamp the segment must carry.
#[test]
fn a_put_reports_the_threshold_and_never_flushes() {
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 2;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    put_one(&mut e, 0, 0, 0, 1);
    assert!(!e.needs_flush(&aid()).unwrap());
    put_one(&mut e, 1, 1, 1, 2);
    assert!(e.needs_flush(&aid()).unwrap());
    assert!(e.store(&aid()).unwrap().manifest().segments.is_empty());
}

#[test]
fn put_cells_stamps_memtable_with_supplied_lsn() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();

    let cells = vec![ArrayPutCell {
        coord: vec![CoordValue::Int64(3), CoordValue::Int64(5)],
        attrs: vec![CellValue::Int64(77)],
        surrogate: nodedb_types::Surrogate::new(1),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    }];
    e.put_cells(&aid(), 0, cells, 42).unwrap();
    let seg = e
        .flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(43))
        .unwrap()
        .unwrap();
    assert_eq!(seg.flush_lsn, 43);

    let pred = MbrQueryPredicate::default();
    let tiles = e.scan_tiles(&aid(), &pred).unwrap();
    assert!(!tiles.is_empty());
}

/// One cell under `Surrogate::ZERO` refuses the whole batch, and the
/// bound cell before it is not buffered either.
#[test]
fn a_batch_with_an_unbound_cell_is_refused_and_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    let cell = |x: i64, surrogate: u32| ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(x)],
        attrs: vec![CellValue::Int64(x)],
        surrogate: nodedb_types::Surrogate::new(surrogate),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    assert!(
        e.put_cells(&aid(), 0, vec![cell(1, 7), cell(2, 0)], 1)
            .is_err()
    );
    assert_eq!(e.store(&aid()).unwrap().memtable.stats().cell_count, 0);
}

/// A cell whose attr value has another type than the schema declares
/// refuses the whole batch with SQLSTATE 42804, and nothing is buffered.
#[test]
fn a_batch_with_a_mistyped_cell_is_refused_and_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    let cell = |x: i64, attr: CellValue| ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(x)],
        attrs: vec![attr],
        surrogate: nodedb_types::Surrogate::new(1 + x as u32),
        system_from_ms: 0,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    let err = e
        .put_cells(
            &aid(),
            0,
            vec![
                cell(1, CellValue::Int64(1)),
                cell(2, CellValue::Float64(2.0)),
            ],
            1,
        )
        .expect_err("mistyped cell");
    assert!(matches!(
        crate::Error::from(err),
        crate::Error::DatatypeMismatch { .. }
    ));
    assert_eq!(e.store(&aid()).unwrap().memtable.stats().cell_count, 0);
}

#[test]
fn put_batch_with_conflicting_later_placement_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    let cell = |x: i64, sys: i64, surrogate: u32| ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(x)],
        attrs: vec![CellValue::Int64(x)],
        surrogate: nodedb_types::Surrogate::new(surrogate),
        system_from_ms: sys,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    // Seed tile version (x=0, sys=10) under placement 1.
    e.put_cells(&aid(), 1, vec![cell(0, 10, 1)], 1).unwrap();

    // Batch under placement 0: first cell is valid, second collides with placement 1.
    assert!(
        e.put_cells(&aid(), 0, vec![cell(1, 20, 2), cell(0, 10, 3)], 2)
            .is_err()
    );
    let store = e.store(&aid()).unwrap();
    assert_eq!(store.memtable.stats().cell_count, 1);
    assert_eq!(store.newest_version_stamp_at(0), None);
}

#[test]
fn delete_batch_with_invalid_later_coord_writes_nothing() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();

    let cells = vec![
        crate::engine::array::wal::ArrayDeleteCell {
            coord: vec![CoordValue::Int64(1), CoordValue::Int64(1)],
            system_from_ms: 10,
            erasure: false,
        },
        crate::engine::array::wal::ArrayDeleteCell {
            coord: vec![CoordValue::Int64(1)], // wrong rank
            system_from_ms: 20,
            erasure: false,
        },
    ];
    assert!(e.delete_cells(&aid(), 0, cells, 1).is_err());
    let store = e.store(&aid()).unwrap();
    assert!(store.memtable.is_empty());
    assert_eq!(store.newest_version_stamp_at(0), None);
}
