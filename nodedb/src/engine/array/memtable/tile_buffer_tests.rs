use super::*;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::tile::cell_payload::OPEN_UPPER;
use nodedb_array::types::domain::{Domain, DomainBound};

fn schema() -> ArraySchema {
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
        .unwrap()
}

fn coord(x: i64, y: i64) -> Vec<CoordValue> {
    vec![CoordValue::Int64(x), CoordValue::Int64(y)]
}

fn put(c: Vec<CoordValue>, a: Vec<CellValue>, sys: i64, vf: i64, vu: i64, lsn: u64) -> PutCell {
    PutCell {
        coord: c,
        attrs: a,
        surrogate: Surrogate::new(1),
        system_from_ms: sys,
        valid_from_ms: vf,
        valid_until_ms: vu,
        placement: 0,
        lsn,
    }
}

fn attrs(v: i64) -> Vec<CellValue> {
    vec![CellValue::Int64(v)]
}

#[test]
fn same_coord_different_system_times_produce_two_entries() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(1, 2), attrs(10), 100, 100, OPEN_UPPER, 1))
        .unwrap();
    m.put_cell(&s, put(coord(1, 2), attrs(20), 200, 200, OPEN_UPPER, 2))
        .unwrap();
    // Two tile versions — different system_from_ms → different TileId.
    assert_eq!(m.tiles.len(), 2);
    let stats = m.stats();
    // Both are live cells.
    assert_eq!(stats.cell_count, 2);
}

#[test]
fn tombstone_appended_not_in_place() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(1, 1), attrs(1), 100, 100, OPEN_UPPER, 1))
        .unwrap();
    // Delete at a later system_from_ms — must NOT remove the earlier tile.
    m.delete_cell(&s, coord(1, 1), 200, 0, 2).unwrap();
    // Two tile versions: the live one and the tombstone one.
    assert_eq!(m.tiles.len(), 2);
    // Only one live cell (the tombstone version doesn't count as live).
    assert_eq!(m.stats().cell_count, 1);
    // The tombstone tile buffer has exactly one entry and it's a tombstone.
    let hilbert = m.tiles.keys().last().unwrap().hilbert_prefix;
    let tombstone_tile_id = TileId::new(hilbert, 200);
    let buf = m.tiles.get(&tombstone_tile_id).unwrap();
    assert_eq!(buf.entry_count(), 1);
    // All entries in the tombstone tile are tombstone sentinels.
    assert_eq!(buf.live_cell_count(), 0);
}

#[test]
fn put_buckets_into_tile() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(1, 2), attrs(10), 0, 0, OPEN_UPPER, 1))
        .unwrap();
    m.put_cell(&s, put(coord(2, 3), attrs(20), 0, 0, OPEN_UPPER, 2))
        .unwrap();
    let stats = m.stats();
    assert_eq!(stats.cell_count, 2);
    assert_eq!(stats.tile_count, 1);
    assert_eq!(stats.max_lsn, 2);
}

#[test]
fn get_cell_bytes_returns_stored_bytes() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(2, 3), attrs(42), 100, 0, OPEN_UPPER, 1))
        .unwrap();
    // Get the tile buffer for the coord.
    let (_, buf) = m.tiles.iter().next().unwrap();
    let bytes = buf.get_cell_bytes(&coord(2, 3));
    assert!(bytes.is_some(), "should find coord (2,3)");
    let absent = buf.get_cell_bytes(&coord(9, 9));
    assert!(absent.is_none(), "absent coord must return None");
}

#[test]
fn iter_tile_versions_newest_first() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(1, 1), attrs(1), 100, 0, OPEN_UPPER, 1))
        .unwrap();
    m.put_cell(&s, put(coord(1, 1), attrs(2), 200, 0, OPEN_UPPER, 2))
        .unwrap();
    m.put_cell(&s, put(coord(1, 1), attrs(3), 300, 0, OPEN_UPPER, 3))
        .unwrap();
    // All three writes map to the same hilbert_prefix (same coord).
    let prefix = m.tiles.keys().next().unwrap().hilbert_prefix;
    let versions: Vec<i64> = m
        .iter_tile_versions(prefix, i64::MAX)
        .map(|(id, _)| id.system_from_ms)
        .collect();
    assert_eq!(versions, vec![300, 200, 100]);
}

#[test]
fn iter_tile_versions_respects_system_as_of() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(1, 1), attrs(1), 100, 0, OPEN_UPPER, 1))
        .unwrap();
    m.put_cell(&s, put(coord(1, 1), attrs(2), 200, 0, OPEN_UPPER, 2))
        .unwrap();
    m.put_cell(&s, put(coord(1, 1), attrs(3), 300, 0, OPEN_UPPER, 3))
        .unwrap();
    let prefix = m.tiles.keys().next().unwrap().hilbert_prefix;
    let versions: Vec<i64> = m
        .iter_tile_versions(prefix, 250)
        .map(|(id, _)| id.system_from_ms)
        .collect();
    assert_eq!(versions, vec![200, 100]);
}

#[test]
fn materialise_carries_valid_time_bounds() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(3, 3), attrs(77), 100, 500, 800, 1))
        .unwrap();
    let (_, buf) = m.tiles.iter().next().unwrap();
    let tile = buf.materialise(&s).unwrap();
    assert_eq!(tile.valid_from_ms, vec![500]);
    assert_eq!(tile.valid_until_ms, vec![800]);
}

#[test]
fn materialise_persists_tombstone_and_erasure_kinds() {
    use nodedb_array::tile::sparse_tile::RowKind;

    let s = schema();
    let mut m = Memtable::new();
    // Live cell at (1,1), sys=100
    m.put_cell(&s, put(coord(1, 1), attrs(10), 100, 0, OPEN_UPPER, 1))
        .unwrap();
    // Tombstone at (2,2), sys=200
    m.delete_cell(&s, coord(2, 2), 200, 0, 2).unwrap();
    // GDPR erasure at (3,3), sys=300
    m.erase_cell(&s, coord(3, 3), 300, 0, 3).unwrap();

    // Each write lands in its own tile (different sys_from_ms / different coord→tile).
    // Collect all tile kinds across all tile buffers.
    let mut live_found = false;
    let mut tombstone_found = false;
    let mut erased_found = false;
    for (_, buf) in m.iter() {
        let tile = buf.materialise(&s).unwrap();
        for &kind in &tile.row_kinds {
            match RowKind::from_u8(kind).unwrap() {
                RowKind::Live => live_found = true,
                RowKind::Tombstone => tombstone_found = true,
                RowKind::GdprErased => erased_found = true,
            }
        }
    }
    assert!(
        live_found,
        "expected at least one Live row in materialised tiles"
    );
    assert!(
        tombstone_found,
        "expected at least one Tombstone row in materialised tiles"
    );
    assert!(
        erased_found,
        "expected at least one GdprErased row in materialised tiles"
    );
}

#[test]
fn drain_yields_sorted_tiles() {
    let s = schema();
    let mut m = Memtable::new();
    m.put_cell(&s, put(coord(8, 8), attrs(1), 0, 0, OPEN_UPPER, 1))
        .unwrap();
    m.put_cell(&s, put(coord(0, 0), attrs(1), 0, 0, OPEN_UPPER, 2))
        .unwrap();
    let drained = m.drain_sorted();
    assert!(drained.windows(2).all(|w| w[0].0 < w[1].0));
    assert!(m.is_empty());
}

/// A live cell always holds a bound surrogate: a put under
/// `Surrogate::ZERO` is refused and buffers nothing, and a materialised
/// tombstone row holds no identity.
#[test]
fn a_cell_under_zero_is_refused_and_a_tombstone_holds_no_identity() {
    let s = schema();
    let mut m = Memtable::new();
    let mut unbound = put(coord(1, 1), attrs(1), 100, 0, OPEN_UPPER, 1);
    unbound.surrogate = Surrogate::ZERO;
    assert!(m.put_cell(&s, unbound).is_err());
    assert!(m.is_empty(), "a refused put buffers nothing");

    m.put_cell(&s, put(coord(1, 1), attrs(1), 100, 0, OPEN_UPPER, 1))
        .unwrap();
    m.delete_cell(&s, coord(1, 2), 100, 0, 2).unwrap();
    for (_, buf) in m.iter() {
        let tile = buf.materialise(&s).unwrap();
        tile.check_stored_identities().unwrap();
        for row in 0..tile.row_count() {
            match tile.row_kind(row).unwrap() {
                RowKind::Live => {
                    assert_eq!(tile.row_surrogate(row).unwrap(), Some(Surrogate::new(1)))
                }
                RowKind::Tombstone | RowKind::GdprErased => {
                    assert_eq!(tile.row_surrogate(row).unwrap(), None)
                }
            }
        }
    }
}

/// A tile version keeps the vShard whose write stored it, and a write
/// of another vShard cannot join that version.
#[test]
fn a_tile_version_keeps_its_placement() {
    let s = schema();
    let mut m = Memtable::new();
    let mut first = put(coord(1, 1), attrs(1), 100, 0, OPEN_UPPER, 1);
    first.placement = 7;
    let tile = m.put_cell(&s, first).unwrap();
    assert_eq!(m.tile(&tile).map(TileBuffer::placement), Some(7));

    let mut other = put(coord(1, 2), attrs(2), 100, 0, OPEN_UPPER, 2);
    other.placement = 8;
    assert!(m.put_cell(&s, other).is_err());
    assert!(m.delete_cell(&s, coord(1, 3), 100, 8, 3).is_err());
    assert_eq!(m.tile(&tile).map(TileBuffer::entry_count), Some(1));

    let erased = m.erase_cell(&s, coord(1, 1), 200, 8, 4).unwrap();
    assert_eq!(m.tile(&erased).map(TileBuffer::placement), Some(8));
}
