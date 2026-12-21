use crate::engine::array::store::{Manifest, SegmentRef};
use nodedb_array::types::TileId;

fn fake_seg(id: &str, level: u8, lsn: u64, lo: u64, hi: u64) -> SegmentRef {
    SegmentRef {
        id: id.into(),
        level,
        min_tile: TileId::snapshot(lo),
        max_tile: TileId::snapshot(hi),
        tile_count: 1,
        flush_lsn: lsn,
    }
}

#[test]
fn picker_orders_inputs_by_flush_lsn() {
    let mut m = Manifest::new(0x1);
    m.append(fake_seg("a", 0, 5, 0, 10));
    m.append(fake_seg("b", 0, 1, 0, 10));
    m.append(fake_seg("c", 0, 9, 0, 10));
    m.append(fake_seg("d", 0, 3, 0, 10));
    let mut inputs: Vec<(u64, String)> = m
        .segments_at_level(0)
        .map(|s| (s.flush_lsn, s.id.clone()))
        .collect();
    inputs.sort_by_key(|(lsn, _)| *lsn);
    assert_eq!(
        inputs.iter().map(|(_, id)| id.as_str()).collect::<Vec<_>>(),
        vec!["b", "d", "a", "c"],
    );
}
