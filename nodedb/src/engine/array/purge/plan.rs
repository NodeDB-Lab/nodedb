// SPDX-License-Identifier: BUSL-1.1

//! Computes which segments to rewrite and what to drop, for a single array
//! at a given system-time cutoff.
//!
//! Pure decision logic — performs no I/O beyond reading the manifest and
//! already-open segment handles. Per-prefix tile-version pooling happens
//! here so the plan accounts for cross-segment supersession.
//!
//! Row decoding (coord encoding, payload extraction, GDPR/tombstone handling)
//! is delegated to `nodedb_array::query::retention::decode_sparse_rows` so
//! this multi-segment planner and the in-segment compaction merger share a
//! single source of truth for retention semantics.

use std::collections::{HashMap, HashSet};

use nodedb_array::ArrayError;
use nodedb_array::query::retention::{DecodedRow, decode_sparse_rows};
use nodedb_array::schema::ArraySchema;
use nodedb_array::segment::reader::TilePayload;
use nodedb_array::tile::sparse_tile::{RowKind, SparseRow, SparseTile, SparseTileBuilder};
use nodedb_array::types::TileId;

use crate::engine::array::store::ArrayStore;

/// Decision for one segment: which tile-versions to drop, and which ceiling
/// tiles to append in their place.
pub struct SegmentPurgeAction {
    /// Segment file identifier (as in `SegmentRef::id`).
    pub segment_id: String,
    /// TileIds within this segment that must be omitted when rewriting it.
    pub drop_tile_ids: HashSet<TileId>,
    /// Synthetic ceiling tiles to append to the rewritten segment.
    ///
    /// Each ceiling tile was computed from the out-of-horizon versions that
    /// are being dropped. A ceiling tile is placed on the earliest-flushed
    /// segment that hosts any tile for its prefix, so exactly one segment
    /// gets the ceiling for each prefix.
    pub emit_ceiling_tiles: Vec<CeilingTile>,
}

/// One synthetic ceiling tile version a purge appends.
pub struct CeilingTile {
    pub tile_id: TileId,
    /// The placement of the newest version the ceiling collapses: the
    /// ceiling stands for that version.
    pub placement: u32,
    pub tile: SparseTile,
}

/// Full purge plan for one array at a given horizon.
pub struct PurgePlan {
    /// One entry per segment that requires rewriting. Segments with no
    /// tiles to drop and no ceiling to emit are excluded.
    pub segment_actions: Vec<SegmentPurgeAction>,
    /// Total cells materialised into ceiling tiles (telemetry).
    pub cells_carried_forward: usize,
}

/// Compute the purge plan for an array whose store is `store` at the
/// system-time ordinal `horizon`.
///
/// Every segment tile version at or below `horizon` is dropped. Per prefix,
/// one ceiling tile stamped `horizon` carries each coordinate's newest row
/// at or below `horizon`: the version a read at `horizon` sees. So every
/// version a newer version at or below the horizon supersedes goes, and the
/// version visible at the horizon stays. A coordinate whose newest row at or
/// below the horizon is a tombstone leaves the store entirely, unless the
/// memtable still holds a version of its prefix at or below the horizon that
/// the tombstone hides.
pub fn plan(
    store: &ArrayStore,
    horizon: i64,
    schema: &ArraySchema,
) -> Result<PurgePlan, ArrayError> {
    if store.manifest().segments.is_empty() {
        return Ok(PurgePlan {
            segment_actions: Vec::new(),
            cells_carried_forward: 0,
        });
    }

    // ── Step 1: Collect all TileEntries tagged with their owning segment id and
    //   flush_lsn (used to choose the ceiling host). ────────────────────────────
    struct TaggedEntry {
        segment_id: String,
        flush_lsn: u64,
        tile_id: TileId,
        placement: u32,
    }

    let mut all_entries: Vec<TaggedEntry> = Vec::new();
    for seg_ref in &store.manifest().segments {
        let handle = match store.segments.get(&seg_ref.id) {
            Some(h) => h,
            None => continue, // segment in manifest but not in open handles — skip
        };
        let reader = handle.reader();
        for entry in reader.tiles() {
            all_entries.push(TaggedEntry {
                segment_id: seg_ref.id.clone(),
                flush_lsn: seg_ref.flush_lsn,
                tile_id: entry.tile_id,
                placement: entry.placement,
            });
        }
    }

    if all_entries.is_empty() {
        return Ok(PurgePlan {
            segment_actions: Vec::new(),
            cells_carried_forward: 0,
        });
    }

    // ── Step 2: Check whether any tile is out-of-horizon. If none, no-op. ──────
    let any_outside = all_entries
        .iter()
        .any(|e| e.tile_id.system_from_ms <= horizon);
    if !any_outside {
        return Ok(PurgePlan {
            segment_actions: Vec::new(),
            cells_carried_forward: 0,
        });
    }

    // ── Step 3: Group the versions at or below the horizon by
    //   hilbert_prefix. Versions above it stay as they are. ──────────────────
    struct PrefixGroup {
        /// (flush_lsn, segment_id, tile_id, placement) for versions at or
        /// below the horizon.
        outside: Vec<(u64, String, TileId, u32)>,
    }

    let mut by_prefix: HashMap<u64, PrefixGroup> = HashMap::new();
    for e in all_entries
        .iter()
        .filter(|e| e.tile_id.system_from_ms <= horizon)
    {
        by_prefix
            .entry(e.tile_id.hilbert_prefix)
            .or_insert_with(|| PrefixGroup {
                outside: Vec::new(),
            })
            .outside
            .push((e.flush_lsn, e.segment_id.clone(), e.tile_id, e.placement));
    }

    // ── Step 4: Per-prefix retention decision. ───────────────────────────────
    // Maps segment_id → (drop_tile_ids, ceiling_tiles).
    let mut seg_drops: HashMap<String, HashSet<TileId>> = HashMap::new();
    let mut seg_ceilings: HashMap<String, Vec<CeilingTile>> = HashMap::new();
    let mut total_cells_carried: usize = 0;

    for (prefix, group) in &mut by_prefix {
        if group.outside.is_empty() {
            continue;
        }

        // A memtable version of this prefix at or below the horizon is
        // older state a dropped tombstone would expose: keep tombstones then.
        let memtable_below = store
            .memtable
            .iter_tile_versions(*prefix, horizon)
            .next()
            .is_some();

        // Sort outside-horizon versions newest → oldest. Break ties on
        // system_from_ms by higher flush_lsn, then descending segment id.
        group.outside.sort_by(|a, b| {
            b.2.system_from_ms
                .cmp(&a.2.system_from_ms)
                .then_with(|| b.0.cmp(&a.0))
                .then_with(|| b.1.cmp(&a.1))
        });

        // Accumulate ceiling: coord_key → DecodedRow.
        let mut ceiling: HashMap<Vec<u8>, DecodedRow> = HashMap::new();
        for (_, seg_id, tile_id, _) in &group.outside {
            let handle = match store.segments.get(seg_id) {
                Some(h) => h,
                None => continue,
            };
            let reader = handle.reader();
            let tile_idx = match reader.tiles().iter().position(|e| e.tile_id == *tile_id) {
                Some(i) => i,
                None => continue,
            };
            let payload = reader.read_tile(tile_idx)?;
            if let TilePayload::Sparse(tile) = &payload {
                for row in decode_sparse_rows(tile)? {
                    ceiling.entry(row.coord_key.clone()).or_insert(row);
                }
            }
        }

        // A lone version at or below the horizon that holds only live rows
        // is already the state at the horizon: nothing to purge.
        let changes = group.outside.len() > 1
            || ceiling.values().any(|row| match row.kind {
                RowKind::GdprErased => true,
                RowKind::Tombstone => !memtable_below,
                RowKind::Live => false,
            });
        if !changes {
            continue;
        }

        // All outside tile-versions are dropped from their owning segments.
        for (_, seg_id, tile_id, _) in &group.outside {
            seg_drops
                .entry(seg_id.clone())
                .or_default()
                .insert(*tile_id);
        }

        // Build the synthetic ceiling SparseTile (excluding GDPR-erased).
        let mut ceiling_rows: Vec<(Vec<u8>, DecodedRow)> = ceiling.into_iter().collect();
        ceiling_rows.sort_by(|a, b| a.0.cmp(&b.0));

        let mut builder = SparseTileBuilder::new(schema);
        let mut cells_in_ceiling: usize = 0;
        for (_key, row) in ceiling_rows {
            match row.kind {
                RowKind::GdprErased => {}
                RowKind::Tombstone if !memtable_below => {}
                RowKind::Tombstone => {
                    builder.push_row(SparseRow::sentinel(&row.coord, RowKind::Tombstone))?;
                    cells_in_ceiling += 1;
                }
                RowKind::Live => {
                    let p = row.payload.ok_or_else(|| ArrayError::SegmentCorruption {
                        detail: "plan: Live row missing payload".into(),
                    })?;
                    builder.push_row(SparseRow::live(
                        &row.coord,
                        &p.attrs,
                        p.surrogate,
                        p.valid_from_ms,
                        p.valid_until_ms,
                    ))?;
                    cells_in_ceiling += 1;
                }
            }
        }

        if cells_in_ceiling > 0 {
            total_cells_carried += cells_in_ceiling;
            let ceiling_tile = builder.build();
            // The ceiling is the state at the horizon. Every kept version of
            // this prefix sits above it (mirrors compaction merger).
            let ceiling_tile_id = TileId::new(*prefix, horizon);
            // The ceiling stands for the newest collapsed version, so it
            // keeps that version's placement.
            let placement = group
                .outside
                .first()
                .map(|(_, _, _, placement)| *placement)
                .ok_or_else(|| ArrayError::SegmentCorruption {
                    detail: "plan: prefix group has no outside-horizon version".into(),
                })?;

            // Host: earliest-flushed segment among all outside-horizon versions
            // for this prefix (lowest flush_lsn wins; among ties, smallest id).
            let host_seg_id = group
                .outside
                .iter()
                .min_by_key(|(lsn, sid, _, _)| (*lsn, sid.clone()))
                .map(|(_, sid, _, _)| sid.clone())
                .ok_or_else(|| ArrayError::SegmentCorruption {
                    detail: "plan: prefix group has no outside-horizon version".into(),
                })?;

            seg_ceilings
                .entry(host_seg_id)
                .or_default()
                .push(CeilingTile {
                    tile_id: ceiling_tile_id,
                    placement,
                    tile: ceiling_tile,
                });
        }
    }

    // ── Step 5: Build SegmentPurgeActions for segments with any work. ─────────
    let mut touched: HashSet<String> = HashSet::new();
    for id in seg_drops.keys() {
        touched.insert(id.clone());
    }
    for id in seg_ceilings.keys() {
        touched.insert(id.clone());
    }

    let mut segment_actions: Vec<SegmentPurgeAction> = Vec::new();
    for seg_id in touched {
        let drop_tile_ids = seg_drops.remove(&seg_id).unwrap_or_default();
        let emit_ceiling_tiles = seg_ceilings.remove(&seg_id).unwrap_or_default();
        segment_actions.push(SegmentPurgeAction {
            segment_id: seg_id,
            drop_tile_ids,
            emit_ceiling_tiles,
        });
    }

    Ok(PurgePlan {
        segment_actions,
        cells_carried_forward: total_cells_carried,
    })
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "plan_tests.rs"]
mod tests;
