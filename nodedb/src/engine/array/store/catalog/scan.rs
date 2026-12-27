// SPDX-License-Identifier: BUSL-1.1

//! Tile/cell scanning and bitemporal ceiling resolution for [`ArrayStore`].

use nodedb_array::query::ceiling::{CeilingParams, CeilingResult, ceiling_resolve_cell};
use nodedb_array::query::region::ArrayRegion;
use nodedb_array::segment::{MbrQueryPredicate, TilePayload};
use nodedb_array::tile::sparse_tile::SparseTile;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::ShardBucket;
use nodedb_types::array_route::shard_bucket_admits;

use super::resolve::AllVersionsFilter;
use super::{ArrayStore, CellVersion};

impl ArrayStore {
    /// Run the MBR predicate against every segment + the memtable.
    /// Returns decoded tile payloads in segment-then-memtable order.
    pub fn scan_tiles(
        &self,
        pred: &MbrQueryPredicate,
    ) -> Result<Vec<TilePayload>, nodedb_array::ArrayError> {
        Ok(self
            .scan_tiles_with_hilbert_prefix(pred)?
            .into_iter()
            .map(|(_hp, tile)| tile)
            .collect())
    }

    /// Like `scan_tiles` but also returns the tile's `hilbert_prefix` so
    /// callers can apply per-shard Hilbert-range filters (distributed agg).
    pub fn scan_tiles_with_hilbert_prefix(
        &self,
        pred: &MbrQueryPredicate,
    ) -> Result<Vec<(u64, TilePayload)>, nodedb_array::ArrayError> {
        let mut out = Vec::new();
        for h in self.segments.values() {
            let reader = h.reader();
            for idx in h.rtree().query(pred) {
                let hilbert_prefix = reader
                    .tiles()
                    .get(idx)
                    .map(|e| e.tile_id.hilbert_prefix)
                    .unwrap_or(0);
                out.push((hilbert_prefix, reader.read_tile(idx)?));
            }
        }
        for (tile_id, buf) in self.memtable.iter() {
            if buf.entry_count() == 0 {
                continue;
            }
            out.push((
                tile_id.hilbert_prefix,
                TilePayload::Sparse(buf.materialise(&self.schema)?),
            ));
        }
        Ok(out)
    }

    /// Bitemporal scan: resolve the ceiling for every cell coordinate at the
    /// given `system_as_of` and optional `valid_at_ms` point.
    ///
    /// Returns one `(hilbert_prefix, SparseTile)` pair per prefix that has at
    /// least one `Live` cell after ceiling resolution. Tombstoned and erased
    /// coords are omitted.
    ///
    /// Also returns `truncated_before_horizon`: `true` when the store contains
    /// at least one tile version but the `system_as_of` cutoff is below every
    /// version's `system_from_ms` (i.e., the cutoff predates all data).
    pub fn scan_tiles_at(
        &self,
        system_as_of: i64,
        valid_at_ms: Option<i64>,
    ) -> Result<(Vec<(u64, SparseTile)>, bool), nodedb_array::ArrayError> {
        self.scan_shard_tiles_at(system_as_of, valid_at_ms, None, None)
    }

    /// [`scan_tiles_at`](Self::scan_tiles_at) over the prefixes that
    /// `shard_bucket` admits and that can hold a cell of `region`. A prefix
    /// either test rejects is never decoded. The tiles returned can still
    /// hold cells outside `region`: the caller filters cells exactly.
    /// `truncated_before_horizon` is computed over the whole store.
    pub fn scan_shard_tiles_at(
        &self,
        system_as_of: i64,
        valid_at_ms: Option<i64>,
        shard_bucket: Option<ShardBucket>,
        region: Option<&ArrayRegion>,
    ) -> Result<(Vec<(u64, SparseTile)>, bool), nodedb_array::ArrayError> {
        let params = CeilingParams {
            system_as_of,
            valid_at_ms,
        };
        let all_prefixes = self.all_hilbert_prefixes();
        let truncated_before_horizon =
            !all_prefixes.is_empty() && !self.any_version_at_or_before(system_as_of);

        let mut out: Vec<(u64, SparseTile)> = Vec::new();
        for prefix in all_prefixes {
            if !shard_bucket_admits(shard_bucket, prefix) {
                continue;
            }
            if let Some(region) = region
                && !self.prefix_may_hold(prefix, system_as_of, region)
            {
                continue;
            }
            if let Some(tile) = self.resolve_prefix_at(prefix, &params)?
                && tile.nnz() > 0
            {
                out.push((prefix, tile));
            }
        }
        Ok((out, truncated_before_horizon))
    }

    /// Stream every **live** cell-version across all system times matching
    /// `filter` and admitted by `shard_bucket`, pruning prefixes and segment
    /// tiles before decoding.
    ///
    /// `emit` receives each matching [`CellVersion`] and returns the updated
    /// inclusive `system_from_ms` ceiling so bounded scans can skip newer tiles.
    pub fn visit_shard_versions_all<E: From<nodedb_array::ArrayError>>(
        &self,
        shard_bucket: Option<ShardBucket>,
        filter: &AllVersionsFilter<'_>,
        mut emit: impl FnMut(CellVersion) -> Result<Option<i64>, E>,
    ) -> Result<(), E> {
        let mut max_sys_ms: Option<i64> = None;
        for prefix in self.all_hilbert_prefixes() {
            if !shard_bucket_admits(shard_bucket, prefix) {
                continue;
            }
            if let Some(region) = filter.region
                && !self.prefix_may_hold(prefix, max_sys_ms.unwrap_or(i64::MAX), region.region())
            {
                continue;
            }
            self.visit_prefix_live_versions(prefix, filter, &mut max_sys_ms, &mut emit)?;
        }
        Ok(())
    }

    /// Audit-log scan: return every **live** cell-version across all system times.
    ///
    /// Each returned entry is `(hilbert_prefix, coord, system_from_ms, payload)`.
    /// Tombstoned and erased versions are skipped — mirrors `versioned_scan_all`
    /// in the document engine.
    ///
    /// When `valid_at_ms` is `Some(vt)`, only versions whose
    /// `valid_from_ms <= vt < valid_until_ms` are included. Only prefixes
    /// that `shard_bucket` admits are read.
    ///
    /// The caller is responsible for sorting and applying limits.
    pub fn scan_tiles_all_versions(
        &self,
        valid_at_ms: Option<i64>,
        shard_bucket: Option<ShardBucket>,
    ) -> Result<Vec<CellVersion>, nodedb_array::ArrayError> {
        let mut out: Vec<CellVersion> = Vec::new();
        let filter = AllVersionsFilter {
            valid_at_ms,
            region: None,
            cell_filter: None,
        };
        self.visit_shard_versions_all::<nodedb_array::ArrayError>(
            shard_bucket,
            &filter,
            |version| {
                out.push(version);
                Ok(None)
            },
        )?;
        Ok(out)
    }

    /// Point lookup: whether `coord` holds a live cell in the current state.
    ///
    /// Tile-pruned: the coordinate's Hilbert prefix selects exactly the
    /// memtable tile versions and segment footer entries that can hold it
    /// (`iter_tile_versions` binary-searches the footer by prefix), and only
    /// those tiles are decoded. The newest version wins, so a coordinate
    /// whose latest version is a tombstone or erasure reports `false`.
    pub fn contains_cell(&self, coord: &[CoordValue]) -> nodedb_array::ArrayResult<bool> {
        Ok(matches!(
            self.ceiling_for_coord(coord, i64::MAX, None)?,
            CeilingResult::Live(_)
        ))
    }

    /// Resolve the ceiling for a specific cell coordinate.
    ///
    /// Returns the raw `CeilingResult` so callers can distinguish between
    /// `Live`, `Tombstoned`, `Erased`, and `NotFound` — unlike `scan_tiles_at`
    /// which collapses Tombstoned/Erased/NotFound into "no row in output tile".
    ///
    /// Useful for testing and diagnostic code that needs the exact sentinel type.
    pub fn ceiling_for_coord(
        &self,
        coord: &[CoordValue],
        system_as_of: i64,
        valid_at_ms: Option<i64>,
    ) -> nodedb_array::ArrayResult<nodedb_array::query::ceiling::CeilingResult> {
        use nodedb_array::query::ceiling::CeilingParams;
        // Find the hilbert_prefix for this coord. A coordinate outside the
        // domain has no tile: a cell write refuses it, so no cell is there.
        let hilbert_prefix = match nodedb_array::tile::tile_id_for_cell(&self.schema, coord, 0) {
            Ok(tile) => tile.hilbert_prefix,
            Err(nodedb_array::ArrayError::CoordOutOfDomain { .. }) => {
                return Ok(CeilingResult::NotFound);
            }
            Err(e) => {
                return Err(nodedb_array::ArrayError::SegmentCorruption {
                    detail: format!("ceiling_for_coord: tile id: {e}"),
                });
            }
        };
        let versions = self.cell_versions_for_coord(hilbert_prefix, coord, system_as_of)?;
        let params = CeilingParams {
            system_as_of,
            valid_at_ms,
        };
        ceiling_resolve_cell(
            versions.iter().map(|(tid, b)| (*tid, b.as_slice())),
            coord,
            &params,
        )
    }

    /// The stamp of the newest version `coord` holds: a live cell, a
    /// tombstone or an erasure, across the memtable and every segment.
    /// `None` when the coordinate holds no version, or lies outside the
    /// domain.
    pub fn newest_cell_stamp(
        &self,
        coord: &[CoordValue],
    ) -> nodedb_array::ArrayResult<Option<i64>> {
        let hilbert_prefix = match nodedb_array::tile::tile_id_for_cell(&self.schema, coord, 0) {
            Ok(tile) => tile.hilbert_prefix,
            Err(nodedb_array::ArrayError::CoordOutOfDomain { .. }) => return Ok(None),
            Err(e) => {
                return Err(nodedb_array::ArrayError::SegmentCorruption {
                    detail: format!("newest_cell_stamp: tile id: {e}"),
                });
            }
        };
        Ok(self
            .cell_versions_for_coord(hilbert_prefix, coord, i64::MAX)?
            .iter()
            .map(|(tile_id, _)| tile_id.system_from_ms)
            .max())
    }
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
