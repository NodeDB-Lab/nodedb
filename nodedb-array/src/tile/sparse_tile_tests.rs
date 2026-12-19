// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::schema::ArraySchemaBuilder;
use crate::schema::attr_spec::{AttrSpec, AttrType};
use crate::schema::dim_spec::{DimSpec, DimType};
use crate::types::domain::{Domain, DomainBound};

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("g")
        .dim(DimSpec::new(
            "chrom",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(24)),
        ))
        .dim(DimSpec::new(
            "pos",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1_000_000)),
        ))
        .attr(AttrSpec::new("variant", AttrType::String, false))
        .attr(AttrSpec::new("qual", AttrType::Float64, true))
        .tile_extents(vec![1, 1_000_000])
        .build()
        .unwrap()
}

#[test]
fn sparse_tile_collects_columns_in_order() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(100)],
        &[CellValue::String("ALT".into()), CellValue::Float64(40.0)],
    )
    .unwrap();
    b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(200)],
        &[CellValue::String("REF".into()), CellValue::Float64(50.0)],
    )
    .unwrap();
    let t = b.build();
    assert_eq!(t.nnz(), 2);
    assert_eq!(t.attr_cols.len(), 2);
    assert_eq!(t.attr_cols[0].len(), 2);
    assert_eq!(t.attr_cols[1].len(), 2);
}

#[test]
fn dim_dict_dedups_repeated_values() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(100)],
        &[CellValue::String("ALT".into()), CellValue::Float64(40.0)],
    )
    .unwrap();
    b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(200)],
        &[CellValue::String("REF".into()), CellValue::Float64(50.0)],
    )
    .unwrap();
    let t = b.build();
    // chrom dictionary should have one entry (1 repeated).
    assert_eq!(t.dim_dicts[0].cardinality(), 1);
    assert_eq!(t.dim_dicts[0].len(), 2);
}

#[test]
fn sparse_tile_rejects_bad_arity() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let r = b.push(
        &[CoordValue::Int64(1)],
        &[CellValue::String("ALT".into()), CellValue::Float64(0.0)],
    );
    assert!(r.is_err());
}

#[test]
fn sparse_tile_rejects_bad_attr_count() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let r = b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(0)],
        &[CellValue::String("ALT".into())],
    );
    assert!(r.is_err());
}

#[test]
fn empty_sparse_tile_has_zero_nnz() {
    let s = schema();
    let t = SparseTile::empty(&s);
    assert_eq!(t.nnz(), 0);
    assert_eq!(t.dim_dicts.len(), 2);
    assert_eq!(t.attr_cols.len(), 2);
}

#[test]
fn sparse_tile_msgpack_roundtrip_carries_valid_time_bounds() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1), CoordValue::Int64(100)],
        attrs: &[CellValue::String("A".into()), CellValue::Float64(1.0)],
        surrogate: Some(Surrogate::new(1)),
        valid_from_ms: 50,
        valid_until_ms: 150,
        kind: RowKind::Live,
    })
    .unwrap();
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(2), CoordValue::Int64(200)],
        attrs: &[CellValue::String("B".into()), CellValue::Float64(2.0)],
        surrogate: Some(Surrogate::new(2)),
        valid_from_ms: 300,
        valid_until_ms: 900,
        kind: RowKind::Live,
    })
    .unwrap();
    let tile = b.build();

    let bytes = zerompk::to_msgpack_vec(&tile).unwrap();
    let decoded: SparseTile = zerompk::from_msgpack(&bytes).unwrap();

    assert_eq!(decoded.valid_from_ms, vec![50, 300]);
    assert_eq!(decoded.valid_until_ms, vec![150, 900]);
    assert_eq!(decoded.nnz(), 2);
}

#[test]
fn sparse_tile_msgpack_roundtrip_carries_row_kinds() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    // Live row
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1), CoordValue::Int64(10)],
        attrs: &[CellValue::String("X".into()), CellValue::Float64(1.0)],
        surrogate: Some(Surrogate::new(1)),
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Live,
    })
    .unwrap();
    // Tombstone row (no attrs)
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(2), CoordValue::Int64(20)],
        attrs: &[],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Tombstone,
    })
    .unwrap();
    // GdprErased row (no attrs)
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(3), CoordValue::Int64(30)],
        attrs: &[],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::GdprErased,
    })
    .unwrap();
    let tile = b.build();

    let bytes = zerompk::to_msgpack_vec(&tile).unwrap();
    let decoded: SparseTile = zerompk::from_msgpack(&bytes).unwrap();

    assert_eq!(decoded.row_kinds.len(), 3);
    assert_eq!(
        RowKind::from_u8(decoded.row_kinds[0]).unwrap(),
        RowKind::Live
    );
    assert_eq!(
        RowKind::from_u8(decoded.row_kinds[1]).unwrap(),
        RowKind::Tombstone
    );
    assert_eq!(
        RowKind::from_u8(decoded.row_kinds[2]).unwrap(),
        RowKind::GdprErased
    );
    assert_eq!(
        decoded.surrogates,
        vec![Some(Surrogate::new(1)), None, None]
    );
    decoded.check_stored_identities().unwrap();
}

/// `Surrogate::ZERO` names no row, so the builder refuses it on any row.
#[test]
fn builder_refuses_a_zero_surrogate() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let r = b.push_row(SparseRow::live(
        &[CoordValue::Int64(1), CoordValue::Int64(10)],
        &[CellValue::String("X".into()), CellValue::Float64(1.0)],
        Surrogate::ZERO,
        0,
        OPEN_UPPER,
    ));
    assert!(r.is_err(), "a live row under ZERO is refused");
    assert_eq!(b.build().row_count(), 0, "the refused row is not stored");
}

/// A tombstone or erasure row names a coordinate, never a row identity.
#[test]
fn builder_refuses_a_sentinel_row_with_an_identity() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let coord = [CoordValue::Int64(1), CoordValue::Int64(10)];
    let mut row = SparseRow::sentinel(&coord, RowKind::Tombstone);
    row.surrogate = Some(Surrogate::new(4));
    assert!(b.push_row(row).is_err());
}

/// A derived row holds no surrogate, so its tile fails the stored-tile
/// check: it can be read but never written to a segment.
#[test]
fn a_derived_row_fails_the_stored_identity_check() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push(
        &[CoordValue::Int64(1), CoordValue::Int64(10)],
        &[CellValue::String("X".into()), CellValue::Float64(1.0)],
    )
    .unwrap();
    let tile = b.build();
    assert_eq!(tile.row_surrogate(0).unwrap(), None);
    assert!(tile.live_surrogate(0).is_err());
    assert!(tile.check_stored_identities().is_err());
}

#[test]
fn stored_identity_check_rejects_mismatched_timestamp_lengths() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push_row(SparseRow::live(
        &[CoordValue::Int64(1), CoordValue::Int64(10)],
        &[CellValue::String("X".into()), CellValue::Float64(1.0)],
        Surrogate::new(1),
        10,
        20,
    ))
    .unwrap();
    let mut bad_from = b.build();
    let mut bad_until = bad_from.clone();
    bad_from.valid_from_ms.clear();
    bad_until.valid_until_ms.clear();

    assert!(matches!(
        bad_from.check_stored_identities(),
        Err(ArrayError::SegmentCorruption { .. })
    ));
    assert!(matches!(
        bad_until.check_stored_identities(),
        Err(ArrayError::SegmentCorruption { .. })
    ));
}

/// A sentinel row carries no attributes; passing attrs within the schema
/// length must be rejected without mutating dim dictionaries or attr columns.
#[test]
fn builder_refuses_sentinel_row_with_attrs_within_schema_len() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let r = b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1), CoordValue::Int64(10)],
        attrs: &[CellValue::String("X".into())],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Tombstone,
    });
    assert!(matches!(r, Err(ArrayError::InvalidOp { .. })));
    let tile = b.build();
    assert_eq!(tile.row_count(), 0);
    assert!(tile.attr_cols.iter().all(|c| c.is_empty()));
    assert!(
        tile.dim_dicts
            .iter()
            .all(|d| d.values.is_empty() && d.is_empty())
    );
}

/// A sentinel row with more attrs than schema columns must return InvalidOp
/// instead of panicking on out-of-bounds attr_cols indexing.
#[test]
fn builder_refuses_sentinel_row_with_excess_attrs_without_panic() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    let r = b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1), CoordValue::Int64(10)],
        attrs: &[
            CellValue::String("X".into()),
            CellValue::Float64(1.0),
            CellValue::Int64(99),
        ],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::GdprErased,
    });
    assert!(matches!(r, Err(ArrayError::InvalidOp { .. })));
    let tile = b.build();
    assert_eq!(tile.row_count(), 0);
    assert!(tile.attr_cols.iter().all(|c| c.is_empty()));
    assert!(
        tile.dim_dicts
            .iter()
            .all(|d| d.values.is_empty() && d.is_empty())
    );
}

#[test]
fn sparse_tile_deduplicates_signed_zero_float_dim() {
    let s = ArraySchemaBuilder::new("fg")
        .dim(DimSpec::new(
            "x",
            DimType::Float64,
            Domain::new(DomainBound::Float64(-10.0), DomainBound::Float64(10.0)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![10])
        .build()
        .unwrap();
    let mut b = SparseTileBuilder::new(&s);
    b.push(&[CoordValue::Float64(-0.0)], &[CellValue::Int64(1)])
        .unwrap();
    b.push(&[CoordValue::Float64(0.0)], &[CellValue::Int64(2)])
        .unwrap();
    let tile = b.build();
    assert_eq!(tile.dim_dicts[0].values.len(), 1);
    assert_eq!(tile.dim_dicts[0].indices, vec![0, 0]);
}
