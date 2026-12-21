use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
use crate::engine::array::test_support::{aid, put_one, schema};
use crate::types::replay_stamp::ReplayStamp;
use tempfile::TempDir;

#[test]
fn put_then_flush_emits_segment() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    put_one(&mut e, 1, 2, 10, 1);
    let seg = e
        .flush(&aid(), ReplayStamp::through(7))
        .unwrap()
        .expect("non-empty flush");
    assert_eq!(seg.level, 0);
    assert_eq!(seg.tile_count, 1);
    assert_eq!(seg.flush_lsn, 7);
    assert!(e.store(&aid()).unwrap().manifest().segments.len() == 1);
}

/// A flushed tile of 8 or more cells is stored with the structural codec.
/// Every one of its cells reads back from the segment.
#[test]
fn a_flushed_structural_tile_reads_back_every_cell() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    // One full 4x4 tile: 16 cells.
    for x in 0..4 {
        for y in 0..4 {
            put_one(&mut e, x, y, x * 4 + y, 1);
        }
    }
    e.flush(&aid(), ReplayStamp::through(1))
        .unwrap()
        .expect("non-empty flush");
    let store = e.store(&aid()).unwrap();
    assert!(store.memtable.is_empty(), "the flush drained the memtable");
    let (tiles, truncated) = store.scan_tiles_at(i64::MAX, None).unwrap();
    assert!(!truncated);
    let cells: u32 = tiles.iter().map(|(_, t)| t.nnz()).sum();
    assert_eq!(cells, 16, "every flushed cell reads back from the segment");
}

#[test]
fn flush_no_op_when_memtable_empty() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    assert!(e.flush(&aid(), ReplayStamp::through(1)).unwrap().is_none());
}

/// A flush that cannot write its segment must leave the memtable untouched.
/// Draining first would take the cells out of memory without putting them
/// anywhere — reads would stop returning them until a restart replayed the
/// WAL, which the coordinated checkpoint now calls this on a timer.
#[test]
fn failed_flush_leaves_the_memtable_intact() {
    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    put_one(&mut e, 1, 2, 10, 1);

    // Take the array's directory away so the segment write has nowhere to
    // land.
    let root = e.store(&aid()).unwrap().root().to_path_buf();
    std::fs::remove_dir_all(&root).unwrap();

    assert!(
        e.flush(&aid(), ReplayStamp::through(7)).is_err(),
        "a flush that cannot write its segment must report the failure, not \
         swallow it — the caller clamps its checkpoint LSN on this Err"
    );
    assert_eq!(
        e.store(&aid()).unwrap().memtable.stats().cell_count,
        1,
        "the cell must still be live in the memtable after the failed flush"
    );

    // And the retry, once the directory is back, still publishes it.
    std::fs::create_dir_all(&root).unwrap();
    let seg = e
        .flush(&aid(), ReplayStamp::through(7))
        .unwrap()
        .expect("retry must flush");
    assert_eq!(seg.tile_count, 1);
    assert!(
        e.store(&aid()).unwrap().memtable.is_empty(),
        "a SUCCESSFUL flush must clear the memtable — the cells are durable now"
    );
}

/// A flush publishes the caller's stamp in the manifest, and a reopened
/// store reads it back: it is what restart replay decides records by.
#[test]
fn a_flush_publishes_its_stamp_in_the_manifest() {
    let dir = TempDir::new().unwrap();
    let stamp = ReplayStamp {
        prefix: 5,
        applied_above: vec![crate::types::replay_stamp::LsnRange { start: 9, end: 9 }],
    };
    {
        let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
        e.open_array(aid(), schema(), 0xCAFE).unwrap();
        put_one(&mut e, 1, 2, 10, 9);
        let seg = e.flush(&aid(), stamp.clone()).unwrap().expect("flush");
        assert_eq!(seg.flush_lsn, 9);
        assert_eq!(e.store(&aid()).unwrap().manifest().replay, stamp);
    }
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), schema(), 0xCAFE).unwrap();
    assert_eq!(e.store(&aid()).unwrap().manifest().replay, stamp);
}
