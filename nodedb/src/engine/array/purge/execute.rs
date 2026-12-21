// SPDX-License-Identifier: BUSL-1.1

//! Executes a [`PurgePlan`] by rewriting affected segments in place.
//!
//! For each [`SegmentPurgeAction`]:
//!
//! 1. Read the source segment, skip dropped tile-versions, copy the rest.
//! 2. Append any synthetic ceiling tiles in TileId order.
//! 3. Write the new segment to a temp file, fsync, rename (atomic).
//! 4. Swap the manifest (replace old → new segment), persist, fsync.
//! 5. Unlink the old segment file.
//!
//! If execution is interrupted between step 3 and step 4 (new file on
//! disk, manifest not yet swapped), a temp file may be left behind. On
//! restart the store re-opens from the durable manifest and ignores
//! orphan `.tmp` files — the next purge run will overwrite them.
//!
//! If a segment becomes fully empty after dropping all its tiles and
//! no ceiling tile is emitted, the segment is removed from the manifest
//! entirely rather than writing an empty file.

use nodedb_array::ArrayError;
use nodedb_array::segment::reader::TilePayload;
use nodedb_array::segment::writer::SegmentWriter;
use nodedb_array::types::TileId;

use crate::engine::array::store::ArrayStore;
use crate::engine::array::store::manifest::SegmentRef;

use super::plan::{PurgePlan, SegmentPurgeAction};

/// Execute the purge plan against `store`.
///
/// Returns the total number of tile-version drops across all segment
/// rewrites. The caller is responsible for any tracing / audit records.
pub fn execute(store: &mut ArrayStore, plan: PurgePlan) -> Result<u64, ArrayError> {
    let mut total_dropped: u64 = 0;

    for action in plan.segment_actions {
        let dropped = rewrite_segment(store, &action)?;
        total_dropped += dropped;
    }

    Ok(total_dropped)
}

/// Intermediate output from the read phase — everything needed to decide
/// what to write and then perform the manifest swap.
enum ReadPhaseResult {
    /// Segment becomes fully empty; remove it.
    RemoveEntirely { seg_ref: SegmentRef },
    /// Segment has surviving content; write a new segment file.
    Rewrite {
        seg_ref: SegmentRef,
        new_bytes: Vec<u8>,
        new_tile_count: u32,
        new_min_tile: TileId,
        new_max_tile: TileId,
    },
    /// Nothing to do (no drops, no ceilings).
    Noop,
}

/// Rewrite one segment according to `action`. Returns the number of
/// tile-versions dropped (i.e. `action.drop_tile_ids.len()`).
fn rewrite_segment(store: &mut ArrayStore, action: &SegmentPurgeAction) -> Result<u64, ArrayError> {
    let dropped_count = action.drop_tile_ids.len() as u64;

    // ── Read phase: all borrows from `store` end before this function ──────────
    // modifies `store`. Collect owned data.
    let result = {
        let seg_ref = store
            .manifest()
            .segments
            .iter()
            .find(|s| s.id == action.segment_id)
            .ok_or_else(|| ArrayError::SegmentCorruption {
                detail: format!("purge: segment {} not in manifest", action.segment_id),
            })?
            .clone();

        let schema_hash = store.schema_hash();
        let kek = store.kek().cloned();

        let handle = store.segments.get(&action.segment_id).ok_or_else(|| {
            ArrayError::SegmentCorruption {
                detail: format!("purge: no open handle for segment {}", action.segment_id),
            }
        })?;

        let reader = handle.reader();
        let source_tiles: Vec<_> = reader.tiles().to_vec();

        let surviving: Vec<TileId> = source_tiles
            .iter()
            .filter(|e| !action.drop_tile_ids.contains(&e.tile_id))
            .map(|e| e.tile_id)
            .collect();

        let has_ceiling = !action.emit_ceiling_tiles.is_empty();
        let is_empty_after_rewrite = surviving.is_empty() && !has_ceiling;

        if is_empty_after_rewrite && dropped_count == 0 {
            ReadPhaseResult::Noop
        } else if is_empty_after_rewrite {
            ReadPhaseResult::RemoveEntirely { seg_ref }
        } else {
            // Build new segment bytes from surviving tiles + ceiling tiles.
            let mut all_output_ids: Vec<TileId> = surviving.clone();
            for ceiling in &action.emit_ceiling_tiles {
                all_output_ids.push(ceiling.tile_id);
            }
            all_output_ids.sort();

            let mut writer = SegmentWriter::new(schema_hash);
            let mut new_min_tile: Option<TileId> = None;
            let mut new_max_tile: Option<TileId> = None;
            let mut new_tile_count: u32 = 0;

            for output_id in &all_output_ids {
                if let Some(ceiling) = action
                    .emit_ceiling_tiles
                    .iter()
                    .find(|ceiling| ceiling.tile_id == *output_id)
                {
                    let ceiling_tile = &ceiling.tile;
                    let has_rows = ceiling_tile.nnz() > 0 || !ceiling_tile.row_kinds.is_empty();
                    if has_rows {
                        writer
                            .append_sparse(*output_id, ceiling.placement, ceiling_tile)
                            .map_err(|e| ArrayError::SegmentCorruption {
                                detail: format!("purge: append ceiling tile: {e}"),
                            })?;
                        update_bounds(&mut new_min_tile, &mut new_max_tile, *output_id);
                        new_tile_count += 1;
                    }
                } else if surviving.contains(output_id) {
                    let (tile_idx, placement) = source_tiles
                        .iter()
                        .enumerate()
                        .find(|(_, e)| e.tile_id == *output_id)
                        .map(|(idx, e)| (idx, e.placement))
                        .ok_or_else(|| ArrayError::SegmentCorruption {
                            detail: format!(
                                "purge: surviving tile {:?} not in source reader",
                                output_id
                            ),
                        })?;
                    let payload = reader.read_tile(tile_idx)?;
                    match &payload {
                        TilePayload::Sparse(tile) => {
                            let has_rows = tile.nnz() > 0 || !tile.row_kinds.is_empty();
                            if has_rows {
                                // A surviving version keeps its placement.
                                writer
                                    .append_sparse(*output_id, placement, tile)
                                    .map_err(|e| ArrayError::SegmentCorruption {
                                        detail: format!("purge: append sparse tile: {e}"),
                                    })?;
                                update_bounds(&mut new_min_tile, &mut new_max_tile, *output_id);
                                new_tile_count += 1;
                            }
                        }
                        TilePayload::Dense(_) => {
                            return Err(ArrayError::SegmentCorruption {
                                detail: format!(
                                    "purge: unexpected dense tile {:?} in segment {}",
                                    output_id, action.segment_id
                                ),
                            });
                        }
                    }
                }
            }

            // `reader`, `handle`, and all borrows of `store` end here at
            // the close of this block. `new_bytes` etc. are owned.
            let new_bytes =
                writer
                    .finish(kek.as_ref())
                    .map_err(|e| ArrayError::SegmentCorruption {
                        detail: format!("purge: segment writer finish: {e}"),
                    })?;

            if new_tile_count == 0 {
                ReadPhaseResult::RemoveEntirely { seg_ref }
            } else {
                ReadPhaseResult::Rewrite {
                    seg_ref,
                    new_bytes,
                    new_tile_count,
                    new_min_tile: new_min_tile.unwrap_or(TileId::snapshot(0)),
                    new_max_tile: new_max_tile.unwrap_or(TileId::snapshot(0)),
                }
            }
        }
        // `reader`, `handle` dropped here — all shared borrows of `store` end.
    };

    // ── Write phase: `store` is now freely mutably borrowable. ────────────────
    match result {
        ReadPhaseResult::Noop => Ok(0),

        ReadPhaseResult::RemoveEntirely { seg_ref } => {
            remove_segment(store, &seg_ref)?;
            Ok(dropped_count)
        }

        ReadPhaseResult::Rewrite {
            seg_ref,
            new_bytes,
            new_tile_count,
            new_min_tile,
            new_max_tile,
        } => {
            let new_seg_id = store.allocate_segment_id();
            let root = store.root().to_path_buf();
            // The shared WAL helper, as the flush and compaction paths use:
            // purge unlinks the source segment once the manifest names this
            // file, so a rename that reaches disk ahead of the data pages would
            // leave the surviving tiles with no other copy.
            nodedb_wal::segment::atomic_write_fsync(&root, &new_seg_id, &new_bytes).map_err(
                |e| ArrayError::SegmentCorruption {
                    detail: format!("purge: write segment {:?}: {e}", root.join(&new_seg_id)),
                },
            )?;

            let new_ref = SegmentRef {
                id: new_seg_id,
                level: seg_ref.level,
                min_tile: new_min_tile,
                max_tile: new_max_tile,
                tile_count: new_tile_count,
                flush_lsn: seg_ref.flush_lsn,
            };

            store
                .replace_segments(std::slice::from_ref(&seg_ref.id), vec![new_ref])
                .map_err(|e| ArrayError::SegmentCorruption {
                    detail: format!("purge: replace_segments: {e}"),
                })?;
            store
                .persist_manifest()
                .map_err(|e| ArrayError::SegmentCorruption {
                    detail: format!("purge: persist_manifest: {e}"),
                })?;
            let _ = store.unlink_segment(&seg_ref.id);
            Ok(dropped_count)
        }
    }
}

/// Remove a segment from the manifest and unlink its file.
fn remove_segment(store: &mut ArrayStore, seg_ref: &SegmentRef) -> Result<(), ArrayError> {
    store
        .replace_segments(std::slice::from_ref(&seg_ref.id), vec![])
        .map_err(|e| ArrayError::SegmentCorruption {
            detail: format!("purge: remove_segments {}: {e}", seg_ref.id),
        })?;
    store
        .persist_manifest()
        .map_err(|e| ArrayError::SegmentCorruption {
            detail: format!("purge: persist_manifest (remove): {e}"),
        })?;
    let _ = store.unlink_segment(&seg_ref.id);
    Ok(())
}

fn update_bounds(min: &mut Option<TileId>, max: &mut Option<TileId>, id: TileId) {
    *min = Some(min.map_or(id, |m| m.min(id)));
    *max = Some(max.map_or(id, |m| m.max(id)));
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[path = "execute_tests.rs"]
mod tests;
