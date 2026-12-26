// SPDX-License-Identifier: BUSL-1.1

//! Cross-source (memtable + segment) version metadata and single-cell
//! version lookup for [`ArrayStore`]'s bitemporal reads.

use std::collections::{HashMap, HashSet};

use nodedb_array::segment::{TilePayload, extract_cell_bytes};
use nodedb_array::types::TileId;
use nodedb_array::types::coord::value::CoordValue;

use super::ArrayStore;
use crate::engine::array::store::segment_handle::SegmentHandle;

/// The newest tile-version stamp a segment holds under each placement,
/// read from its footer.
pub(super) fn segment_newest_stamps(handle: &SegmentHandle) -> HashMap<u32, i64> {
    let mut newest: HashMap<u32, i64> = HashMap::new();
    for entry in handle.reader().tiles() {
        raise_newest_stamp(&mut newest, entry.placement, entry.tile_id.system_from_ms);
    }
    newest
}

/// Raise the newest stamp of `placement` in `newest` to `stamp`.
fn raise_newest_stamp(newest: &mut HashMap<u32, i64>, placement: u32, stamp: i64) {
    let held = newest.entry(placement).or_insert(stamp);
    *held = (*held).max(stamp);
}

/// Raise each placement's newest stamp in `into` to its stamp in `from`.
pub(super) fn merge_newest_stamps(into: &mut HashMap<u32, i64>, from: HashMap<u32, i64>) {
    for (placement, stamp) in from {
        raise_newest_stamp(into, placement, stamp);
    }
}

impl ArrayStore {
    /// The newest tile-version stamp the store holds under any placement,
    /// across every segment and the memtable. `None` for an empty store.
    pub fn newest_version_stamp(&self) -> Option<i64> {
        self.newest_stamps.values().copied().max()
    }

    /// The newest tile-version stamp the store holds under `placement`. A
    /// write placed there stamps above it, so it sorts after every version
    /// of its cell. One placement's writes apply in the same order on every
    /// replica, so every replica raises alike. `None` when the placement
    /// holds no version. The value never falls: a rolled-back memtable tile
    /// can leave it above the true newest, which only raises a later stamp
    /// further.
    pub fn newest_version_stamp_at(&self, placement: u32) -> Option<i64> {
        self.newest_stamps.get(&placement).copied()
    }

    /// Raise [`Self::newest_version_stamp_at`] of `placement` to `stamp`.
    pub(crate) fn note_version_stamp(&mut self, placement: u32, stamp: i64) {
        raise_newest_stamp(&mut self.newest_stamps, placement, stamp);
    }

    /// Raise the newest stamps to every placement's newest in `stamps`.
    pub(super) fn note_version_stamps(&mut self, stamps: HashMap<u32, i64>) {
        merge_newest_stamps(&mut self.newest_stamps, stamps);
    }

    /// Collect every distinct `hilbert_prefix` present in any tile version,
    /// across both the memtable and all open segments.
    pub(super) fn all_hilbert_prefixes(&self) -> HashSet<u64> {
        let mut all_prefixes: HashSet<u64> = HashSet::new();
        for h in self.segments.values() {
            for entry in h.reader().tiles() {
                all_prefixes.insert(entry.tile_id.hilbert_prefix);
            }
        }
        for (tile_id, _) in self.memtable.iter() {
            all_prefixes.insert(tile_id.hilbert_prefix);
        }
        all_prefixes
    }

    /// Whether any tile version is at or before `system_as_of`, across every
    /// prefix of the store. Read from the segment footers and the memtable's
    /// tile ids, so no tile is decoded. A stored tile version holds at least
    /// one row: flush and compaction write no empty tile.
    pub(super) fn any_version_at_or_before(&self, system_as_of: i64) -> bool {
        let in_segments = self.segments.values().any(|h| {
            h.reader()
                .tiles()
                .iter()
                .any(|entry| entry.tile_id.system_from_ms <= system_as_of)
        });
        in_segments
            || self.memtable.iter().any(|(tile_id, buf)| {
                buf.entry_count() > 0 && tile_id.system_from_ms <= system_as_of
            })
    }

    /// Flush LSN per segment id, from the manifest.
    pub(super) fn segment_flush_lsns(&self) -> HashMap<&str, u64> {
        self.manifest
            .segments
            .iter()
            .map(|seg| (seg.id.as_str(), seg.flush_lsn))
            .collect()
    }

    /// Build a `(TileId, raw_bytes)` list for a specific `coord` across all
    /// versions (memtable + segments), ordered newest-first by `system_from_ms`,
    /// breaking ties by higher `flush_lsn` and descending segment id.
    pub(super) fn cell_versions_for_coord(
        &self,
        hilbert_prefix: u64,
        coord: &[CoordValue],
        system_as_of: i64,
    ) -> Result<Vec<(TileId, Vec<u8>)>, nodedb_array::ArrayError> {
        let mut versions: Vec<(TileId, Vec<u8>)> = Vec::new();

        // Memtable (most recent writes, already newest-first from iter_tile_versions).
        for (tile_id, buf) in self
            .memtable
            .iter_tile_versions(hilbert_prefix, system_as_of)
        {
            if let Some(bytes) = buf.get_cell_bytes(coord) {
                versions.push((tile_id, bytes.to_vec()));
            }
        }

        // Segment versions — gather all qualifying versions across all segments,
        // then sort newest-first so memtable + segment ordering is correct.
        let flush_lsns = self.segment_flush_lsns();
        let mut seg_versions: Vec<(&str, u64, TileId, Vec<u8>)> = Vec::new();
        for (seg_id, h) in &self.segments {
            let flush_lsn = flush_lsns.get(seg_id.as_str()).copied().unwrap_or(0);
            let reader = h.reader();
            for item in reader.iter_tile_versions(hilbert_prefix, system_as_of)? {
                let (tile_id, tile_payload) = item?;
                if let TilePayload::Sparse(sparse) = &tile_payload
                    && let Some(bytes) = extract_cell_bytes(sparse, coord)?
                {
                    seg_versions.push((seg_id.as_str(), flush_lsn, tile_id, bytes));
                }
            }
        }
        seg_versions.sort_by(|a, b| {
            b.2.system_from_ms
                .cmp(&a.2.system_from_ms)
                .then_with(|| b.1.cmp(&a.1))
                .then_with(|| b.0.cmp(a.0))
        });
        versions.extend(
            seg_versions
                .into_iter()
                .map(|(_, _, id, bytes)| (id, bytes)),
        );

        Ok(versions)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_array::query::ceiling::CeilingParams;
    use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
    use nodedb_array::schema::dim_spec::{DimSpec, DimType};
    use nodedb_array::schema::{ArraySchema, ArraySchemaBuilder};
    use nodedb_array::segment::SegmentWriter;
    use nodedb_array::tile::sparse_tile::{SparseRow, SparseTileBuilder};
    use nodedb_array::types::CellValue;
    use nodedb_array::types::TileId;
    use nodedb_array::types::coord::value::CoordValue;
    use nodedb_array::types::domain::{Domain, DomainBound};
    use nodedb_types::Surrogate;

    use crate::engine::array::store::ArrayStore;
    use crate::engine::array::store::manifest::{SegmentRef, segment_path};
    use crate::engine::array::store::segment_handle::SegmentHandle;

    const SCHEMA_HASH: u64 = 0xCAFE;

    fn test_schema() -> Arc<ArraySchema> {
        Arc::new(
            ArraySchemaBuilder::new("tie_test")
                .dim(DimSpec::new(
                    "x",
                    DimType::Int64,
                    Domain::new(DomainBound::Int64(0), DomainBound::Int64(100)),
                ))
                .attr(AttrSpec::new("v", AttrType::Int64, false))
                .tile_extents(vec![10])
                .build()
                .expect("valid schema"),
        )
    }

    fn write_seg(store: &mut ArrayStore, seg_id: &str, flush_lsn: u64, sys_ms: i64, val: i64) {
        let tile_id = TileId {
            hilbert_prefix: 7,
            system_from_ms: sys_ms,
        };
        let mut builder = SparseTileBuilder::new(&store.schema);
        builder
            .push_row(SparseRow::live(
                &[CoordValue::Int64(1)],
                &[CellValue::Int64(val)],
                Surrogate::new(1),
                0,
                i64::MAX,
            ))
            .expect("push row");
        let tile = builder.build();
        let mut writer = SegmentWriter::new(SCHEMA_HASH);
        writer
            .append_sparse(tile_id, 0, &tile)
            .expect("append sparse");
        let bytes = writer.finish(None).expect("finish segment");
        let path = segment_path(&store.root, seg_id);
        std::fs::write(&path, bytes).expect("write segment");
        let handle = SegmentHandle::open(&path, seg_id.to_string(), SCHEMA_HASH, None)
            .expect("open segment");
        store.segments.insert(seg_id.to_string(), handle);
        store.manifest.segments.push(SegmentRef {
            id: seg_id.to_string(),
            level: 0,
            min_tile: tile_id,
            max_tile: tile_id,
            tile_count: 1,
            flush_lsn,
        });
    }

    #[test]
    fn equal_system_time_breaks_ties_by_flush_lsn_then_segment_id() {
        let dir = tempfile::tempdir().expect("tempdir");
        let schema = test_schema();
        let mut store = ArrayStore::open(dir.path().to_path_buf(), schema, SCHEMA_HASH, None)
            .expect("open store");

        write_seg(&mut store, "0000000001.ndas", 10, 500, 1);
        write_seg(&mut store, "0000000002.ndas", 20, 500, 2);
        write_seg(&mut store, "0000000003.ndas", 20, 500, 3);

        let coord = [CoordValue::Int64(1)];
        let versions = store
            .cell_versions_for_coord(7, &coord, i64::MAX)
            .expect("versions");
        assert_eq!(versions.len(), 3);
        let decoded: Vec<i64> = versions
            .iter()
            .map(|(_, bytes)| {
                let p =
                    nodedb_array::tile::cell_payload::CellPayload::decode(bytes).expect("decode");
                match p.attrs[0] {
                    CellValue::Int64(v) => v,
                    _ => panic!("unexpected attr"),
                }
            })
            .collect();
        assert_eq!(decoded, vec![3, 2, 1]);

        let params = CeilingParams {
            system_as_of: i64::MAX,
            valid_at_ms: None,
        };
        let resolved = store
            .resolve_prefix_at(7, &params)
            .expect("resolve")
            .expect("some tile");
        let col = resolved.attr_cols[0].first().expect("value");
        assert!(matches!(col, CellValue::Int64(3)));
    }
}
