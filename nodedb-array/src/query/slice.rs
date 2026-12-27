// SPDX-License-Identifier: Apache-2.0

//! Coordinate-range slice over a sparse tile.
//!
//! A [`Slice`] carries one optional [`DimRange`] per schema dimension
//! (None = unconstrained). Bounds are typed [`DomainBound`]s so the
//! filter dispatches by dim type without re-parsing.
//!
//! Two entry points:
//! * [`tile_overlaps_slice`] — cheap MBR-only check; the query
//!   executor calls this against each segment tile entry to skip
//!   non-overlapping tiles before any payload decode.
//! * [`slice_sparse`] — per-cell filter, returns a new [`SparseTile`]
//!   containing only the surviving cells (preserving column order).

use crate::error::ArrayResult;
use crate::schema::ArraySchema;
use crate::tile::sparse_tile::{SparseRow, SparseTile, SparseTileBuilder};
use crate::types::cell_value::value::CellValue;
use crate::types::coord::value::CoordValue;
use crate::types::domain::DomainBound;

/// Inclusive-by-default closed range on one dim. `lo`/`hi` variants
/// must match the dim's type — mismatches are silently treated as
/// "does not intersect" (the cell drops out). A NaN bound compares with
/// nothing, so its range matches no cell.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct DimRange {
    pub lo: DomainBound,
    pub hi: DomainBound,
}

impl DimRange {
    pub fn new(lo: DomainBound, hi: DomainBound) -> Self {
        Self { lo, hi }
    }
}

/// Slice predicate. `dim_ranges.len()` must equal `schema.arity()`.
#[derive(
    Debug,
    Clone,
    Default,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct Slice {
    pub dim_ranges: Vec<Option<DimRange>>,
}

impl Slice {
    pub fn new(dim_ranges: Vec<Option<DimRange>>) -> Self {
        Self { dim_ranges }
    }
}

/// True if a tile's per-dim MBR overlaps every constrained dim range.
/// An empty `dim_ranges` (no constraints) trivially overlaps.
pub fn tile_overlaps_slice(
    dim_mins: &[DomainBound],
    dim_maxs: &[DomainBound],
    slice: &Slice,
) -> bool {
    for (i, range) in slice.dim_ranges.iter().enumerate() {
        let Some(r) = range else { continue };
        let Some(tile_min) = dim_mins.get(i) else {
            return false;
        };
        let Some(tile_max) = dim_maxs.get(i) else {
            return false;
        };
        if !(bound_le(&r.lo, tile_max) && bound_le(tile_min, &r.hi)) {
            return false;
        }
    }
    true
}

/// True if a tile's per-dim MBR lies inside every constrained dim range, so
/// every cell of the tile passes the slice. A bound of another type than
/// its range never lies inside it.
pub fn tile_within_slice(
    dim_mins: &[DomainBound],
    dim_maxs: &[DomainBound],
    slice: &Slice,
) -> bool {
    for (i, range) in slice.dim_ranges.iter().enumerate() {
        let Some(r) = range else { continue };
        let (Some(tile_min), Some(tile_max)) = (dim_mins.get(i), dim_maxs.get(i)) else {
            return false;
        };
        if !(bound_le(&r.lo, tile_min) && bound_le(tile_max, &r.hi)) {
            return false;
        }
    }
    true
}

/// [`slice_sparse`] over an owned tile. A tile of live rows only whose MBR
/// lies inside the slice is returned as it is, with no rebuild.
pub fn slice_sparse_owned(
    schema: &ArraySchema,
    tile: SparseTile,
    slice: &Slice,
) -> ArrayResult<SparseTile> {
    use crate::tile::sparse_tile::RowKind;
    let all_live = tile.row_kinds.iter().all(|&k| k == RowKind::Live.as_u8());
    if all_live && tile_within_slice(&tile.mbr.dim_mins, &tile.mbr.dim_maxs, slice) {
        return Ok(tile);
    }
    slice_sparse(schema, &tile, slice)
}

/// Filter cells in `tile` to those whose coords pass every dim range.
/// Result is a freshly-built [`SparseTile`] — dictionaries shrink to
/// surviving values, MBR/attr_stats are recomputed.
pub fn slice_sparse(
    schema: &ArraySchema,
    tile: &SparseTile,
    slice: &Slice,
) -> ArrayResult<SparseTile> {
    filter_sparse(schema, tile, |coord| cell_in_slice(coord, slice))
}

/// Keep the live cells of `tile` whose coordinate passes `keep`. Result is a
/// freshly-built [`SparseTile`] — dictionaries shrink to surviving values,
/// MBR/attr_stats are recomputed. Sentinel rows never survive.
pub fn filter_sparse(
    schema: &ArraySchema,
    tile: &SparseTile,
    keep: impl Fn(&[CoordValue]) -> bool,
) -> ArrayResult<SparseTile> {
    use crate::tile::sparse_tile::RowKind;
    let mut b = SparseTileBuilder::new(schema);
    let n = tile.row_count();
    let mut live_idx = 0usize;
    for row in 0..n {
        // Sentinel rows carry no payload and must not be emitted into slice results.
        if tile.row_kind(row)? != RowKind::Live {
            continue;
        }
        let coord: Vec<CoordValue> = tile
            .dim_dicts
            .iter()
            .map(|d| d.values[d.indices[row] as usize].clone())
            .collect();
        if !keep(&coord) {
            live_idx += 1;
            continue;
        }
        let attr_row = live_idx;
        live_idx += 1;
        let attrs: Vec<CellValue> = tile
            .attr_cols
            .iter()
            .map(|col| col[attr_row].clone())
            .collect();
        // A stored cell keeps its identity; a derived row keeps none.
        let surrogate = tile.row_surrogate(row)?;
        let valid_from_ms = tile.valid_from_ms.get(row).copied().unwrap_or(0);
        let valid_until_ms = tile
            .valid_until_ms
            .get(row)
            .copied()
            .unwrap_or(nodedb_types::OPEN_UPPER);
        b.push_row(SparseRow {
            coord: &coord,
            attrs: &attrs,
            surrogate,
            valid_from_ms,
            valid_until_ms,
            kind: crate::tile::sparse_tile::RowKind::Live,
        })?;
    }
    Ok(b.build())
}

/// True if `coord` passes every constrained dim range of `slice`.
pub fn cell_in_slice(coord: &[CoordValue], slice: &Slice) -> bool {
    for (i, range) in slice.dim_ranges.iter().enumerate() {
        let Some(r) = range else { continue };
        let Some(c) = coord.get(i) else {
            return false;
        };
        let cb = coord_to_bound(c);
        if !(bound_le(&r.lo, &cb) && bound_le(&cb, &r.hi)) {
            return false;
        }
    }
    true
}

/// True if `a` is at or below `b`. Bounds of two types, and a NaN, do not
/// compare, so the answer is false.
fn bound_le(a: &DomainBound, b: &DomainBound) -> bool {
    match (a, b) {
        (DomainBound::Int64(x), DomainBound::Int64(y)) => x <= y,
        (DomainBound::Float64(x), DomainBound::Float64(y)) => x <= y,
        (DomainBound::TimestampMs(x), DomainBound::TimestampMs(y)) => x <= y,
        (DomainBound::String(x), DomainBound::String(y)) => x <= y,
        _ => false,
    }
}

fn coord_to_bound(c: &CoordValue) -> DomainBound {
    match c {
        CoordValue::Int64(v) => DomainBound::Int64(*v),
        CoordValue::Float64(v) => DomainBound::Float64(*v),
        CoordValue::TimestampMs(v) => DomainBound::TimestampMs(*v),
        CoordValue::String(v) => DomainBound::String(v.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ArraySchemaBuilder;
    use crate::schema::attr_spec::{AttrSpec, AttrType};
    use crate::schema::dim_spec::{DimSpec, DimType};
    use crate::types::domain::Domain;

    fn schema() -> ArraySchema {
        ArraySchemaBuilder::new("g")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(99)),
            ))
            .dim(DimSpec::new(
                "y",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(99)),
            ))
            .attr(AttrSpec::new("v", AttrType::Int64, true))
            .tile_extents(vec![10, 10])
            .build()
            .unwrap()
    }

    fn tile(rows: &[(i64, i64, i64)]) -> SparseTile {
        let s = schema();
        let mut b = SparseTileBuilder::new(&s);
        for (x, y, v) in rows {
            b.push(
                &[CoordValue::Int64(*x), CoordValue::Int64(*y)],
                &[CellValue::Int64(*v)],
            )
            .unwrap();
        }
        b.build()
    }

    #[test]
    fn slice_keeps_only_in_range_cells() {
        let s = schema();
        let t = tile(&[(0, 0, 1), (5, 5, 2), (9, 9, 3)]);
        let sl = Slice::new(vec![
            Some(DimRange::new(DomainBound::Int64(4), DomainBound::Int64(10))),
            None,
        ]);
        let out = slice_sparse(&s, &t, &sl).unwrap();
        assert_eq!(out.nnz(), 2);
    }

    #[test]
    fn empty_slice_keeps_everything() {
        let s = schema();
        let t = tile(&[(0, 0, 1), (5, 5, 2)]);
        let sl = Slice::new(vec![None, None]);
        let out = slice_sparse(&s, &t, &sl).unwrap();
        assert_eq!(out.nnz(), 2);
    }

    #[test]
    fn slice_over_never_written_region_is_empty() {
        // A sparse array only materializes written cells. Slicing a coordinate
        // region that overlaps none of them returns an empty result cleanly —
        // no crash, no error.
        let s = schema();
        let t = tile(&[(0, 0, 1), (5, 5, 2), (9, 9, 3)]);
        let sl = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Int64(50),
                DomainBound::Int64(60),
            )),
            Some(DimRange::new(
                DomainBound::Int64(50),
                DomainBound::Int64(60),
            )),
        ]);
        let out = slice_sparse(&s, &t, &sl).unwrap();
        assert_eq!(out.nnz(), 0);
    }

    #[test]
    fn mbr_overlap_skip_disjoint() {
        let mins = vec![DomainBound::Int64(0), DomainBound::Int64(0)];
        let maxs = vec![DomainBound::Int64(9), DomainBound::Int64(9)];
        let sl = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Int64(20),
                DomainBound::Int64(30),
            )),
            None,
        ]);
        assert!(!tile_overlaps_slice(&mins, &maxs, &sl));
    }

    #[test]
    fn mbr_overlap_accepts_intersection() {
        let mins = vec![DomainBound::Int64(0), DomainBound::Int64(0)];
        let maxs = vec![DomainBound::Int64(9), DomainBound::Int64(9)];
        let sl = Slice::new(vec![
            Some(DimRange::new(DomainBound::Int64(5), DomainBound::Int64(15))),
            None,
        ]);
        assert!(tile_overlaps_slice(&mins, &maxs, &sl));
    }

    #[test]
    fn mbr_within_needs_both_bounds_inside() {
        let mins = vec![DomainBound::Int64(5), DomainBound::Int64(0)];
        let maxs = vec![DomainBound::Int64(9), DomainBound::Int64(9)];
        let inside = Slice::new(vec![
            Some(DimRange::new(DomainBound::Int64(5), DomainBound::Int64(9))),
            None,
        ]);
        assert!(tile_within_slice(&mins, &maxs, &inside));
        assert!(tile_within_slice(&mins, &maxs, &Slice::default()));
        let partial = Slice::new(vec![
            Some(DimRange::new(DomainBound::Int64(6), DomainBound::Int64(20))),
            None,
        ]);
        assert!(!tile_within_slice(&mins, &maxs, &partial));
        let other_type = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Float64(0.0),
                DomainBound::Float64(100.0),
            )),
            None,
        ]);
        assert!(!tile_within_slice(&mins, &maxs, &other_type));
    }

    #[test]
    fn mbr_overlap_rejects_type_mismatched_range() {
        let mins = vec![DomainBound::Int64(0), DomainBound::Int64(0)];
        let maxs = vec![DomainBound::Int64(9), DomainBound::Int64(9)];
        let full_mismatch = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Float64(0.0),
                DomainBound::Float64(10.0),
            )),
            None,
        ]);
        assert!(!tile_overlaps_slice(&mins, &maxs, &full_mismatch));

        let mixed_bounds = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Int64(0),
                DomainBound::Float64(10.0),
            )),
            None,
        ]);
        assert!(!tile_overlaps_slice(&mins, &maxs, &mixed_bounds));
    }

    #[test]
    fn slice_drops_cells_on_type_mismatched_range() {
        let s = schema();
        let t = tile(&[(0, 0, 1), (5, 5, 2), (9, 9, 3)]);
        let coord = [CoordValue::Int64(5), CoordValue::Int64(5)];

        let full_mismatch = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Float64(0.0),
                DomainBound::Float64(10.0),
            )),
            None,
        ]);
        assert!(!cell_in_slice(&coord, &full_mismatch));
        assert_eq!(slice_sparse(&s, &t, &full_mismatch).unwrap().nnz(), 0);

        let mixed_bounds = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Int64(0),
                DomainBound::Float64(10.0),
            )),
            None,
        ]);
        assert!(!cell_in_slice(&coord, &mixed_bounds));
        assert_eq!(slice_sparse(&s, &t, &mixed_bounds).unwrap().nnz(), 0);
    }

    #[test]
    fn slice_sparse_owned_drops_cells_on_type_mismatched_range() {
        let s = schema();
        let t = tile(&[(0, 0, 1), (5, 5, 2), (9, 9, 3)]);
        let mismatch = Slice::new(vec![
            Some(DimRange::new(
                DomainBound::Float64(0.0),
                DomainBound::Float64(10.0),
            )),
            None,
        ]);
        let out = slice_sparse_owned(&s, t, &mismatch).unwrap();
        assert_eq!(out.nnz(), 0);
    }

    #[test]
    fn a_nan_bound_matches_no_cell_and_no_tile() {
        let float = DomainBound::Float64;
        for (lo, hi) in [(f64::NAN, 9.0), (0.0, f64::NAN), (f64::NAN, f64::NAN)] {
            let range = Slice::new(vec![Some(DimRange::new(float(lo), float(hi)))]);
            assert!(!cell_in_slice(&[CoordValue::Float64(5.0)], &range));
            assert!(!tile_overlaps_slice(&[float(4.0)], &[float(6.0)], &range));
            assert!(!tile_within_slice(&[float(4.0)], &[float(6.0)], &range));
        }
        let closed = Slice::new(vec![Some(DimRange::new(float(5.0), float(6.0)))]);
        assert!(cell_in_slice(&[CoordValue::Float64(5.0)], &closed));
        assert!(cell_in_slice(&[CoordValue::Float64(6.0)], &closed));
    }
}
