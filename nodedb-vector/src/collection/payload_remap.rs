// SPDX-License-Identifier: Apache-2.0

//! Compaction ID remapping for [`PayloadIndexSet`].

use roaring::RoaringBitmap;

use super::payload_index::{PayloadIndexBitmaps, PayloadIndexSet};

impl PayloadIndexSet {
    /// Remap global node IDs belonging to one compacted sealed segment starting
    /// at `base_id`. IDs mapped to `u32::MAX` are removed, surviving segment
    /// IDs shift to `base_id + new_local`, and IDs in other segments stay
    /// unchanged. Keys whose bitmaps become empty are pruned.
    pub fn remap(&mut self, base_id: u32, id_map: &[u32]) {
        if id_map.is_empty() {
            return;
        }
        let seg_start = u64::from(base_id);
        let seg_end = seg_start + id_map.len() as u64;
        for idx in self.indexes_map_mut().values_mut() {
            match &mut idx.bitmaps {
                PayloadIndexBitmaps::Equality(map) => {
                    map.retain(|_, bm| {
                        remap_bitmap(bm, base_id, seg_start, seg_end, id_map);
                        !bm.is_empty()
                    });
                }
                PayloadIndexBitmaps::Range(map) => {
                    map.retain(|_, bm| {
                        remap_bitmap(bm, base_id, seg_start, seg_end, id_map);
                        !bm.is_empty()
                    });
                }
            }
        }
    }
}

fn remap_bitmap(
    bm: &mut RoaringBitmap,
    base_id: u32,
    seg_start: u64,
    seg_end: u64,
    id_map: &[u32],
) {
    let (Some(min_id), Some(max_id)) = (bm.min(), bm.max()) else {
        return;
    };
    if u64::from(max_id) < seg_start || u64::from(min_id) >= seg_end {
        return;
    }
    let mut rebuilt = RoaringBitmap::new();
    for id in bm.iter() {
        let id64 = u64::from(id);
        if id64 >= seg_start && id64 < seg_end {
            let new_local = id_map[(id - base_id) as usize];
            if new_local != u32::MAX {
                rebuilt.insert(base_id + new_local);
            }
        } else {
            rebuilt.insert(id);
        }
    }
    *bm = rebuilt;
}
