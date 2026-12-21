use super::*;
use tempfile::TempDir;

fn seg(id: &str, level: u8, lsn: u64) -> SegmentRef {
    SegmentRef {
        id: id.into(),
        level,
        min_tile: TileId::snapshot(0),
        max_tile: TileId::snapshot(0),
        tile_count: 1,
        flush_lsn: lsn,
    }
}

#[test]
fn persist_and_reload_round_trip() {
    let dir = TempDir::new().unwrap();
    let mut m = Manifest::new(0xCAFE);
    m.append(seg("0001.ndas", 0, 5));
    m.persist(dir.path()).unwrap();
    let loaded = Manifest::load_or_new(dir.path(), 0xCAFE).unwrap();
    assert_eq!(loaded.schema_hash, 0xCAFE);
    assert_eq!(loaded.segments.len(), 1);
    assert_eq!(loaded.replay, ReplayStamp::default());
}

#[test]
fn load_missing_returns_empty_manifest() {
    let dir = TempDir::new().unwrap();
    let m = Manifest::load_or_new(dir.path(), 0x1).unwrap();
    assert!(m.segments.is_empty());
    assert_eq!(m.replay, ReplayStamp::default());
}

#[test]
fn replace_swaps_segments_and_keeps_the_stamp() {
    let mut m = Manifest::new(0x1);
    m.replay = ReplayStamp::through(2);
    m.append(seg("a", 0, 1));
    m.append(seg("b", 0, 2));
    m.replace(&["a".into(), "b".into()], vec![seg("c", 1, 2)]);
    assert_eq!(m.segments.len(), 1);
    assert_eq!(m.segments[0].id, "c");
    assert_eq!(m.replay, ReplayStamp::through(2));
}

#[test]
fn the_stamp_round_trips_through_persist() {
    let dir = TempDir::new().unwrap();
    let mut m = Manifest::new(0xCAFE);
    m.replay = ReplayStamp {
        prefix: 5,
        applied_above: vec![crate::types::replay_stamp::LsnRange { start: 9, end: 9 }],
    };
    m.persist(dir.path()).unwrap();
    let loaded = Manifest::load_or_new(dir.path(), 0xCAFE).unwrap();
    assert_eq!(loaded.replay, m.replay);
}
