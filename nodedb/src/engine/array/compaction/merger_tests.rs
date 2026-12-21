use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
use crate::engine::array::test_support::{aid, flush_if_full, put_one, schema};
use crate::engine::array::wal::ArrayPutCell;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use tempfile::TempDir;

fn put_versioned(e: &mut ArrayEngine, x: i64, y: i64, v: i64, sys_ms: i64, lsn: u64) {
    e.put_cells(
        &aid(),
        0,
        vec![ArrayPutCell {
            coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
            attrs: vec![CellValue::Int64(v)],
            surrogate: nodedb_types::Surrogate::new((x * 100 + y + 1) as u32),
            system_from_ms: sys_ms,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
        }],
        lsn,
    )
    .unwrap();
    flush_if_full(e, &aid(), lsn);
}

#[test]
fn versioned_tiles_preserved_through_merge() {
    // Write 4 versions of the same cell at distinct system_from_ms so each
    // flush produces one L0 segment with a unique TileId.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    put_versioned(&mut e, 0, 0, 10, 100, 1);
    put_versioned(&mut e, 0, 0, 20, 200, 2);
    put_versioned(&mut e, 0, 0, 30, 300, 3);
    put_versioned(&mut e, 0, 0, 40, 400, 4);
    assert_eq!(e.store(&aid()).unwrap().manifest().segments.len(), 4);
    let merged = e.maybe_compact(&aid(), None).unwrap();
    assert!(merged);
    let m = e.store(&aid()).unwrap().manifest();
    assert_eq!(m.segments.len(), 1);
    // All 4 tile versions (distinct system_from_ms) must survive.
    assert_eq!(m.segments[0].tile_count, 4);
}

/// A merge with a horizon keeps the version a read at the horizon sees,
/// even when a newer version above the horizon supersedes it, and drops
/// the versions that version supersedes.
#[test]
fn retention_keeps_the_version_visible_at_the_horizon() {
    use nodedb_array::query::ceiling::CeilingResult;

    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    put_versioned(&mut e, 0, 0, 10, 100, 1);
    put_versioned(&mut e, 0, 0, 20, 200, 2);
    put_versioned(&mut e, 0, 0, 30, 300, 3);
    put_versioned(&mut e, 0, 0, 40, 400, 4);
    assert!(e.maybe_compact(&aid(), Some(250)).unwrap());

    let store = e.store(&aid()).unwrap();
    assert_eq!(
        store.manifest().segments[0].tile_count,
        3,
        "the ceiling at 250 plus the versions at 300 and 400"
    );
    let at = |sys: i64| match store
        .ceiling_for_coord(&[CoordValue::Int64(0), CoordValue::Int64(0)], sys, None)
        .unwrap()
    {
        CeilingResult::Live(p) => p.attrs,
        other => panic!("expected a live cell at {sys}: {other:?}"),
    };
    assert_eq!(at(250), vec![CellValue::Int64(20)]);
    assert_eq!(at(299), vec![CellValue::Int64(20)]);
    assert_eq!(at(300), vec![CellValue::Int64(30)]);
    assert!(matches!(
        store
            .ceiling_for_coord(&[CoordValue::Int64(0), CoordValue::Int64(0)], 249, None)
            .unwrap(),
        CeilingResult::NotFound
    ));
}

/// The compacted segment's name must come out of the store's monotonic
/// allocator, not from the input names. Deriving `max(input seq) + 1`
/// yields a number the allocator has not consumed, so the very next flush
/// allocates the same name and its `rename` lands on top of the live
/// compacted file — the manifest then names one file at two levels and the
/// merged cells are gone until a restart re-derives the counter.
#[test]
fn compaction_output_name_is_never_handed_out_to_a_later_flush() {
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();
    // Four threshold flushes → four L0 segments → the picker fires.
    for i in 0..4 {
        let lsn = (i as u64) + 1;
        put_one(&mut e, i, 0, i, lsn);
        flush_if_full(&mut e, &aid(), lsn);
    }
    assert!(e.maybe_compact(&aid(), None).unwrap());

    let (root, compacted_id) = {
        let store = e.store(&aid()).unwrap();
        let m = store.manifest();
        assert_eq!(m.segments.len(), 1);
        (store.root().to_path_buf(), m.segments[0].id.clone())
    };
    let compacted_bytes = std::fs::read(root.join(&compacted_id)).unwrap();

    // The next flush must not be able to claim that name.
    put_one(&mut e, 5, 0, 5, 5);
    flush_if_full(&mut e, &aid(), 5);

    let m = e.store(&aid()).unwrap().manifest();
    let ids: Vec<&str> = m.segments.iter().map(|s| s.id.as_str()).collect();
    let unique: std::collections::HashSet<&str> = ids.iter().copied().collect();
    assert_eq!(
        unique.len(),
        ids.len(),
        "manifest names the same segment file twice: {ids:?}"
    );
    assert_eq!(
        std::fs::read(root.join(&compacted_id)).unwrap(),
        compacted_bytes,
        "the flush overwrote the live compacted segment {compacted_id}"
    );
}

#[test]
fn merger_preserves_tombstone_and_erasure_rows_inside_horizon() {
    use crate::engine::array::wal::ArrayDeleteCell;
    use nodedb_array::segment::SegmentReader;
    use nodedb_array::tile::sparse_tile::RowKind;

    // Write a live cell, tombstone, and erasure — each in their own flush
    // so we get separate segments — then compact and confirm all three kinds
    // survive in the merged output.
    let dir = TempDir::new().unwrap();
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.open_array(aid(), schema(), 0x1).unwrap();

    // Segment 1: live cell at (1,0)
    put_one(&mut e, 1, 0, 10, 1);
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(2))
        .unwrap();

    // Segment 2: tombstone at (2,0) system=200
    e.delete_cells(
        &aid(),
        0,
        vec![ArrayDeleteCell {
            coord: vec![CoordValue::Int64(2), CoordValue::Int64(0)],
            system_from_ms: 200,
            erasure: false,
        }],
        3,
    )
    .unwrap();
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(4))
        .unwrap();

    // Segment 3: GDPR erasure at (3,0) system=300
    e.gdpr_erase_cell(
        &aid(),
        0,
        vec![CoordValue::Int64(3), CoordValue::Int64(0)],
        300,
        5,
    )
    .unwrap();
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(6))
        .unwrap();

    // Segment 4: another live cell to reach the L0_TRIGGER threshold.
    put_one(&mut e, 4, 0, 40, 7);
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(8))
        .unwrap();

    loop {
        if !e.maybe_compact(&aid(), None).unwrap() {
            break;
        }
    }

    let store = e.store(&aid()).unwrap();
    let mut found_tombstone = false;
    let mut found_erased = false;
    for seg in &store.manifest().segments {
        let seg_path = store.root().join(&seg.id);
        let bytes = std::fs::read(&seg_path).unwrap();
        let reader = SegmentReader::open(&bytes).unwrap();
        for idx in 0..reader.tile_count() {
            if let nodedb_array::segment::TilePayload::Sparse(tile) = reader.read_tile(idx).unwrap()
            {
                for &kind_byte in &tile.row_kinds {
                    match RowKind::from_u8(kind_byte).unwrap() {
                        RowKind::Tombstone => found_tombstone = true,
                        RowKind::GdprErased => found_erased = true,
                        RowKind::Live => {}
                    }
                }
            }
        }
    }
    assert!(
        found_tombstone,
        "merged segment must preserve tombstone rows"
    );
    assert!(
        found_erased,
        "merged segment must preserve GDPR-erased rows"
    );
}

/// A live row after a tombstone row reads its own attributes and keeps
/// its own surrogate: attribute columns hold live rows only, and the
/// tombstone carries no identity.
#[test]
fn a_live_row_after_a_tombstone_keeps_its_attrs_and_identity() {
    use super::MergedTile;
    use nodedb_array::tile::sparse_tile::{RowKind, SparseRow, SparseTileBuilder};

    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let dead = [CoordValue::Int64(1), CoordValue::Int64(1)];
    let live = [CoordValue::Int64(2), CoordValue::Int64(2)];
    b.push_row(SparseRow::sentinel(&dead, RowKind::Tombstone))
        .unwrap();
    b.push_row(SparseRow::live(
        &live,
        &[CellValue::Int64(7)],
        nodedb_types::Surrogate::new(9),
        0,
        i64::MAX,
    ))
    .unwrap();
    let mut merged = MergedTile::empty(0);
    merged.absorb_sparse(&s, &b.build()).unwrap();
    let tile = merged.into_sparse(&s).unwrap();
    tile.check_stored_identities().unwrap();
    assert_eq!(tile.attr_cols[0], vec![CellValue::Int64(7)]);
    assert_eq!(
        tile.surrogates,
        vec![None, Some(nodedb_types::Surrogate::new(9))]
    );
}
