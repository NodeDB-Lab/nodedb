use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};
use tempfile::TempDir;

use super::super::error::ArrayStoreError;
use super::super::segments::parse_segment_seq;
use super::*;

fn schema() -> Arc<ArraySchema> {
    Arc::new(
        ArraySchemaBuilder::new("a")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .dim(DimSpec::new(
                "y",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![4, 4])
            .build()
            .unwrap(),
    )
}

#[test]
fn open_creates_directory_and_empty_manifest() {
    let dir = TempDir::new().unwrap();
    let s = ArrayStore::open(dir.path().join("g"), schema(), 0xCAFE, None).unwrap();
    assert_eq!(s.manifest().segments.len(), 0);
    assert_eq!(s.schema_hash(), 0xCAFE);
    assert_eq!(s.allocate_segment_id_peek(), "0000000001.ndas");
}

/// An array whose segments were flushed under at-rest encryption must reopen
/// when the key is supplied. Opening the manifest's segments before the key is
/// available makes every such array permanently unopenable — the cells the
/// segments hold are no longer in the WAL, the checkpoint that followed the
/// flush truncated it.
#[test]
fn reopen_supplies_the_kek_to_encrypted_segments() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::store_dir::array_dir;
    use crate::engine::array::test_support::{aid, put_one, schema as engine_schema};
    use nodedb_wal::crypto::WalEncryptionKey;

    let dir = TempDir::new().unwrap();
    let kek = WalEncryptionKey::from_bytes(&[0x5A; 32]).unwrap();

    // Write and flush one encrypted (SEGA) segment.
    {
        let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
        cfg.flush_cell_threshold = 1;
        let mut e = ArrayEngine::new(cfg).unwrap();
        e.set_kek(kek.clone());
        e.open_array(aid(), engine_schema(), 0xBEEF).unwrap();
        put_one(&mut e, 1, 1, 7, 1);
        e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(1))
            .unwrap();
        assert_eq!(e.store(&aid()).unwrap().manifest().segments.len(), 1);
    }

    // Reopening with the key must succeed and see the segment.
    let mut cfg = ArrayEngineConfig::new(dir.path().to_path_buf());
    cfg.flush_cell_threshold = 1;
    let mut e = ArrayEngine::new(cfg).unwrap();
    e.set_kek(kek);
    e.open_array(aid(), engine_schema(), 0xBEEF).unwrap();
    assert_eq!(e.store(&aid()).unwrap().manifest().segments.len(), 1);

    // Reopening WITHOUT the key must still be the typed error it always was —
    // a missing key may never be treated as "open it as plaintext".
    // `ArrayStore` is not `Debug`, so match the result rather than `expect_err`.
    match ArrayStore::open(array_dir(dir.path(), &aid()), engine_schema(), 0xBEEF, None) {
        Ok(_) => panic!("encrypted segment without a KEK must not open"),
        Err(err) => assert!(
            matches!(err, ArrayStoreError::Segment(_)),
            "expected a typed segment-open error, got {err:?}"
        ),
    }
}

/// `contains_cell` reports the newest version only: a live put is found,
/// a later tombstone hides it, a re-put after the tombstone restores it,
/// and a coordinate never written stays absent. Covers the memtable and
/// the flushed-segment source.
#[test]
fn contains_cell_reports_newest_version_across_memtable_and_segments() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{aid, put_one, schema as engine_schema};
    use crate::engine::array::wal::ArrayDeleteCell;
    use nodedb_array::types::coord::value::CoordValue;

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), engine_schema(), 0xC0DE).unwrap();
    let coord = |x: i64, y: i64| vec![CoordValue::Int64(x), CoordValue::Int64(y)];

    // Never written.
    assert!(
        !e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 1))
            .unwrap()
    );

    // Live in the memtable.
    put_one(&mut e, 1, 1, 7, 1);
    assert!(
        e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 1))
            .unwrap()
    );
    // A different coordinate in the same tile is still absent.
    assert!(
        !e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 2))
            .unwrap()
    );

    // Flushed to a segment: still found.
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(2))
        .unwrap();
    assert!(
        e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 1))
            .unwrap()
    );

    // Tombstone at a later system time hides it.
    e.delete_cells(
        &aid(),
        0,
        vec![ArrayDeleteCell {
            coord: coord(1, 1),
            system_from_ms: 10,
            erasure: false,
        }],
        3,
    )
    .unwrap();
    assert!(
        !e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 1))
            .unwrap()
    );

    // Re-put at a later system time restores it.
    e.put_cells(
        &aid(),
        0,
        vec![crate::engine::array::wal::ArrayPutCell {
            coord: coord(1, 1),
            attrs: vec![nodedb_array::types::cell_value::value::CellValue::Int64(8)],
            // The surrogate `put_one` binds to (1, 1).
            surrogate: nodedb_types::Surrogate::new(102),
            system_from_ms: 20,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
        }],
        4,
    )
    .unwrap();
    assert!(
        e.store(&aid())
            .unwrap()
            .contains_cell(&coord(1, 1))
            .unwrap()
    );
}

/// A region scan skips every prefix whose footer MBRs miss the region.
/// A prefix whose newer version tombstones a cell inside the region is
/// still read, so the tombstone hides the older cell.
#[test]
fn a_region_scan_reads_only_prefixes_that_can_hold_its_cells() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{aid, put_one, schema as engine_schema};
    use crate::engine::array::wal::ArrayDeleteCell;
    use crate::types::replay_stamp::ReplayStamp;
    use nodedb_array::query::slice::{DimRange, Slice};

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), engine_schema(), 0xD1CE).unwrap();
    // One cell in tile (0, 0), one in tile (2, 2).
    put_one(&mut e, 1, 1, 7, 1);
    put_one(&mut e, 9, 9, 8, 2);
    e.flush(&aid(), ReplayStamp::through(2)).unwrap();

    let low = || Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(3)));
    let region = ArrayRegion::new(Slice::new(vec![low(), low()]), None);
    let (tiles, _) = e
        .store(&aid())
        .unwrap()
        .scan_shard_tiles_at(i64::MAX, None, None, Some(&region))
        .unwrap();
    assert_eq!(tiles.len(), 1, "the far tile's prefix is pruned");
    assert_eq!(tiles[0].1.nnz(), 1);

    e.delete_cells(
        &aid(),
        0,
        vec![ArrayDeleteCell {
            coord: vec![CoordValue::Int64(1), CoordValue::Int64(1)],
            system_from_ms: 10,
            erasure: false,
        }],
        3,
    )
    .unwrap();
    e.flush(&aid(), ReplayStamp::through(3)).unwrap();
    let (tiles, _) = e
        .store(&aid())
        .unwrap()
        .scan_shard_tiles_at(i64::MAX, None, None, Some(&region))
        .unwrap();
    assert!(
        tiles.iter().all(|(_, t)| t.nnz() == 0),
        "the tombstone hides the cell: {} tiles",
        tiles.len()
    );
}

/// The newest stamp of a coordinate counts a tombstone, reads the
/// memtable and the segments, and ignores every other coordinate.
#[test]
fn newest_cell_stamp_counts_tombstones_across_sources() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{aid, put_one, schema as engine_schema};
    use crate::engine::array::wal::ArrayDeleteCell;

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), engine_schema(), 0xC0DE).unwrap();
    let coord = |x: i64, y: i64| vec![CoordValue::Int64(x), CoordValue::Int64(y)];
    let newest = |e: &ArrayEngine, x: i64, y: i64| {
        e.store(&aid())
            .unwrap()
            .newest_cell_stamp(&coord(x, y))
            .unwrap()
    };

    assert_eq!(newest(&e, 1, 1), None);
    put_one(&mut e, 1, 1, 7, 1);
    assert_eq!(newest(&e, 1, 1), Some(0));
    e.flush(&aid(), crate::types::replay_stamp::ReplayStamp::through(2))
        .unwrap();
    e.delete_cells(
        &aid(),
        0,
        vec![ArrayDeleteCell {
            coord: coord(1, 1),
            system_from_ms: 10,
            erasure: false,
        }],
        3,
    )
    .unwrap();
    assert_eq!(newest(&e, 1, 1), Some(10));
    assert_eq!(newest(&e, 1, 2), None, "another coordinate holds nothing");
}

#[test]
fn parse_seq_round_trips() {
    assert_eq!(parse_segment_seq("0000000042.ndas"), Some(42));
    assert_eq!(parse_segment_seq("garbage"), None);
}

#[test]
fn all_versions_visit_prunes_out_of_region_prefixes() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{aid, schema as engine_schema};
    use crate::engine::array::wal::ArrayPutCell;
    use crate::types::replay_stamp::ReplayStamp;
    use nodedb_array::query::slice::{DimRange, Slice};
    use nodedb_array::types::cell_value::value::CellValue;

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), engine_schema(), 0xA11).unwrap();
    let mk = |x: i64, y: i64, v: i64, sys: i64| ArrayPutCell {
        coord: vec![CoordValue::Int64(x), CoordValue::Int64(y)],
        attrs: vec![CellValue::Int64(v)],
        surrogate: nodedb_types::Surrogate::new((x * 10 + y + 1) as u32),
        system_from_ms: sys,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
    };
    // Two tiles in separate prefixes, each written across two segments.
    e.put_cells(&aid(), 0, vec![mk(1, 1, 10, 100), mk(9, 9, 90, 100)], 1)
        .unwrap();
    e.flush(&aid(), ReplayStamp::through(1)).unwrap();
    e.put_cells(&aid(), 0, vec![mk(1, 1, 20, 200), mk(9, 9, 95, 200)], 2)
        .unwrap();
    e.flush(&aid(), ReplayStamp::through(2)).unwrap();

    let low = || Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(3)));
    let region = ArrayRegion::new(Slice::new(vec![low(), low()]), None);
    let prepared = region.prepare();
    let filter = AllVersionsFilter {
        valid_at_ms: None,
        region: Some(&prepared),
        cell_filter: None,
    };
    let mut versions = Vec::new();
    e.store(&aid())
        .unwrap()
        .visit_shard_versions_all::<nodedb_array::ArrayError>(None, &filter, |v| {
            versions.push((v.1, v.2));
            Ok(None)
        })
        .unwrap();
    versions.sort_by_key(|(_, sys)| *sys);
    assert_eq!(
        versions,
        vec![
            (vec![CoordValue::Int64(1), CoordValue::Int64(1)], 100),
            (vec![CoordValue::Int64(1), CoordValue::Int64(1)], 200),
        ]
    );
}

impl ArrayStore {
    // Test-only helper that doesn't bump the counter so we can
    // observe the next id without consuming it.
    fn allocate_segment_id_peek(&self) -> String {
        format!("{:010}.ndas", self.next_segment_seq)
    }
}

/// The tile outside the region holds a damaged block. A visit that reads it
/// fails, so a visit that succeeds did not read it.
#[test]
fn all_versions_visit_does_not_read_a_tile_outside_the_region() {
    use crate::engine::array::engine::{ArrayEngine, ArrayEngineConfig};
    use crate::engine::array::test_support::{aid, put_one, schema as engine_schema};
    use crate::types::replay_stamp::ReplayStamp;
    use nodedb_array::query::slice::{DimRange, Slice};

    let dir = TempDir::new().unwrap();
    let mut e = ArrayEngine::new(ArrayEngineConfig::new(dir.path().to_path_buf())).unwrap();
    e.open_array(aid(), engine_schema(), 0xA11).unwrap();
    put_one(&mut e, 1, 1, 10, 1);
    put_one(&mut e, 9, 9, 90, 2);
    e.flush(&aid(), ReplayStamp::through(2)).unwrap();

    let store = e.store(&aid()).unwrap();
    let (id, handle) = store.segments.iter().next().unwrap();
    let far = DomainBound::Int64(9);
    let offset = handle
        .reader()
        .tiles()
        .iter()
        .find(|t| t.mbr.dim_mins[0] == far)
        .expect("the tile of the far cell")
        .offset as usize;
    let copy = dir.path().join("damaged");
    std::fs::create_dir_all(&copy).unwrap();
    for entry in std::fs::read_dir(&store.root).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(entry.path(), copy.join(entry.file_name())).unwrap();
    }
    let segment = copy.join(id);
    let mut bytes = std::fs::read(&segment).unwrap();
    bytes[offset..offset + 16]
        .iter_mut()
        .for_each(|b| *b ^= 0xFF);
    std::fs::write(&segment, bytes).unwrap();
    let damaged = ArrayStore::open(copy, engine_schema(), 0xA11, None).unwrap();

    let low = || Some(DimRange::new(DomainBound::Int64(0), DomainBound::Int64(3)));
    let near = ArrayRegion::new(Slice::new(vec![low(), low()]), None);
    let visit = |region: &ArrayRegion| {
        let prepared = region.prepare();
        let filter = AllVersionsFilter {
            valid_at_ms: None,
            region: Some(&prepared),
            cell_filter: None,
        };
        let mut seen = 0;
        damaged
            .visit_shard_versions_all::<nodedb_array::ArrayError>(None, &filter, |_| {
                seen += 1;
                Ok(None)
            })
            .map(|()| seen)
    };
    assert_eq!(visit(&near).unwrap(), 1);
    let whole = ArrayRegion::new(Slice::new(vec![None, None]), None);
    assert!(visit(&whole).is_err(), "the damaged tile must not decode");
}
