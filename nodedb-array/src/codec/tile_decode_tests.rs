// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::codec::tile_encode::encode_sparse_tile;
use crate::schema::ArraySchemaBuilder;
use crate::schema::attr_spec::{AttrSpec, AttrType};
use crate::schema::dim_spec::{DimSpec, DimType};
use crate::tile::sparse_tile::{RowKind, SparseRow, SparseTileBuilder};
use crate::types::cell_value::value::CellValue;
use crate::types::coord::value::CoordValue;
use crate::types::domain::{Domain, DomainBound};
use nodedb_types::{OPEN_UPPER, Surrogate};

fn schema() -> crate::schema::ArraySchema {
    ArraySchemaBuilder::new("t")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(1_000_000)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![1000])
        .build()
        .unwrap()
}

fn make_tile(s: &crate::schema::ArraySchema, n: usize) -> SparseTile {
    let mut b = SparseTileBuilder::new(s);
    for i in 0..n {
        b.push_row(SparseRow {
            coord: &[CoordValue::Int64(i as i64)],
            attrs: &[CellValue::Int64(i as i64 * 2)],
            surrogate: Some(Surrogate::new(i as u32 + 1)),
            valid_from_ms: i as i64,
            valid_until_ms: OPEN_UPPER,
            kind: RowKind::Live,
        })
        .unwrap();
    }
    b.build()
}

fn roundtrip(tile: &SparseTile) -> SparseTile {
    let mut buf = Vec::new();
    encode_sparse_tile(tile, &mut buf).unwrap();
    decode_sparse_tile(&buf).unwrap()
}

fn encode_structural_with_timestamps(
    tile: &SparseTile,
    valid_from_ms: &[i64],
    valid_until_ms: &[i64],
) -> Vec<u8> {
    use crate::codec::attr_col::encode_attr_col;
    use crate::codec::column_codec::{encode_row_kinds, encode_surrogates, encode_timestamps_col};
    use crate::codec::coord_rle::encode_coord_axis_rle;

    let write_chunk = |chunk: &[u8], out: &mut Vec<u8>| {
        out.extend_from_slice(&(chunk.len() as u32).to_le_bytes());
        out.extend_from_slice(chunk);
    };

    let mut out = vec![CodecTag::Structural.as_byte(), SUPPORTED_PAYLOAD_VERSION];
    out.extend_from_slice(&(tile.surrogates.len() as u32).to_le_bytes());
    out.extend_from_slice(&(tile.dim_dicts.len() as u32).to_le_bytes());
    for dict in &tile.dim_dicts {
        let mut axis_buf = Vec::new();
        encode_coord_axis_rle(dict, &mut axis_buf).unwrap();
        write_chunk(&axis_buf, &mut out);
    }
    let live_surrogates: Vec<_> = tile.surrogates.iter().copied().flatten().collect();
    write_chunk(&encode_surrogates(&live_surrogates).unwrap(), &mut out);
    write_chunk(&encode_row_kinds(&tile.row_kinds), &mut out);
    write_chunk(&encode_timestamps_col(&[]), &mut out);
    write_chunk(&encode_timestamps_col(valid_from_ms), &mut out);
    write_chunk(&encode_timestamps_col(valid_until_ms), &mut out);
    out.extend_from_slice(&(tile.attr_cols.len() as u32).to_le_bytes());
    for col in &tile.attr_cols {
        write_chunk(&encode_attr_col(col).unwrap(), &mut out);
    }
    out
}

#[test]
fn empty_tile_roundtrip() {
    let s = schema();
    let tile = SparseTile::empty(&s);
    let out = roundtrip(&tile);
    assert_eq!(out.surrogates, tile.surrogates);
    assert_eq!(out.row_kinds, tile.row_kinds);
}

#[test]
fn small_tile_roundtrip() {
    let s = schema();
    let tile = make_tile(&s, 4);
    let out = roundtrip(&tile);
    assert_eq!(out.valid_from_ms, tile.valid_from_ms);
    assert_eq!(out.attr_cols, tile.attr_cols);
}

#[test]
fn structural_tile_roundtrip() {
    let s = schema();
    let tile = make_tile(&s, 50);
    let out = roundtrip(&tile);
    assert_eq!(out.surrogates.len(), tile.surrogates.len());
    assert_eq!(out.valid_from_ms, tile.valid_from_ms);
    assert_eq!(out.valid_until_ms, tile.valid_until_ms);
    assert_eq!(out.attr_cols, tile.attr_cols);
    assert_eq!(out.row_kinds, tile.row_kinds);
}

#[test]
fn one_thousand_cells_roundtrip() {
    let s = schema();
    let tile = make_tile(&s, 1000);
    let out = roundtrip(&tile);
    assert_eq!(out.surrogates.len(), 1000);
    assert_eq!(out.dim_dicts[0].indices, tile.dim_dicts[0].indices);
}

#[test]
fn tombstone_rows_roundtrip() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    for i in 0..20 {
        b.push_row(SparseRow {
            coord: &[CoordValue::Int64(i)],
            attrs: &[CellValue::Int64(i)],
            surrogate: Some(Surrogate::new(i as u32 + 1)),
            valid_from_ms: 0,
            valid_until_ms: OPEN_UPPER,
            kind: RowKind::Live,
        })
        .unwrap();
    }
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(99)],
        attrs: &[],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Tombstone,
    })
    .unwrap();
    let tile = b.build();
    let out = roundtrip(&tile);
    assert_eq!(out.row_kinds, tile.row_kinds);
    assert_eq!(out.surrogates, tile.surrogates);
    assert_eq!(out.surrogates[20], None);
}

/// A structural payload whose live-row surrogate column is one short is
/// refused: a live row never decodes without its identity.
#[test]
fn a_live_row_without_a_stored_surrogate_is_refused() {
    let kinds = [
        RowKind::Live.as_u8(),
        RowKind::Tombstone.as_u8(),
        RowKind::Live.as_u8(),
    ];
    assert!(spread_live_surrogates(&kinds, vec![Surrogate::new(1)]).is_err());
    assert!(
        spread_live_surrogates(
            &kinds,
            vec![Surrogate::new(1), Surrogate::new(2), Surrogate::new(3)]
        )
        .is_err(),
        "a surrogate left over after the last live row is refused"
    );
    assert_eq!(
        spread_live_surrogates(&kinds, vec![Surrogate::new(1), Surrogate::new(2)]).unwrap(),
        vec![Some(Surrogate::new(1)), None, Some(Surrogate::new(2))]
    );
}

#[test]
fn a_hostile_frame_length_is_corruption() {
    let data = u32::MAX.to_le_bytes();
    let mut pos = 0;
    let error = read_framed(&data, &mut pos).unwrap_err();
    assert!(matches!(error, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn a_position_near_the_top_of_the_address_space_is_corruption() {
    let mut pos = usize::MAX - 2;
    assert!(read_framed(&[0u8; 16], &mut pos).is_err());
}

#[test]
fn a_structural_body_of_every_short_length_is_corruption() {
    for len in 0..8 {
        let error = decode_structural(&vec![0u8; len], None).unwrap_err();
        assert!(matches!(error, ArrayError::SegmentCorruption { .. }));
    }
}

/// A body holds no axes, so the next frame is the surrogates. Its length
/// field is all ones.
#[test]
fn a_hostile_length_inside_a_tile_is_corruption() {
    let mut payload = vec![CodecTag::Structural as u8, SUPPORTED_PAYLOAD_VERSION];
    payload.extend_from_slice(&0u32.to_le_bytes());
    payload.extend_from_slice(&0u32.to_le_bytes());
    payload.extend_from_slice(&u32::MAX.to_le_bytes());
    let error = decode_sparse_tile(&payload).unwrap_err();
    assert!(matches!(error, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn every_truncation_of_a_real_tile_is_refused_without_a_panic() {
    let s = schema();
    let mut buf = Vec::new();
    encode_sparse_tile(&make_tile(&s, 50), &mut buf).unwrap();
    for len in 0..buf.len() {
        assert!(decode_sparse_tile(&buf[..len]).is_err(), "length {len}");
    }
}

#[test]
fn huge_axis_count_in_tiny_structural_payload_is_rejected_before_allocation() {
    let mut body = Vec::new();
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&(MAX_AXES_PER_TILE as u32).to_le_bytes());
    let error = decode_structural(&body, None).unwrap_err();
    assert!(matches!(error, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn invalid_version_returns_error() {
    let s = schema();
    let tile = make_tile(&s, 20);
    let mut buf = Vec::new();
    encode_sparse_tile(&tile, &mut buf).unwrap();
    // Corrupt the version byte.
    buf[1] = 99;
    let err = decode_sparse_tile(&buf).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn valid_time_variants_roundtrip() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1)],
        attrs: &[CellValue::Int64(10)],
        surrogate: Some(Surrogate::new(1)),
        valid_from_ms: 100,
        valid_until_ms: 500,
        kind: RowKind::Live,
    })
    .unwrap();
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(2)],
        attrs: &[CellValue::Int64(20)],
        surrogate: Some(Surrogate::new(2)),
        valid_from_ms: 200,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Live,
    })
    .unwrap();
    // need >=8 to get Structural
    for i in 3..20 {
        b.push_row(SparseRow {
            coord: &[CoordValue::Int64(i)],
            attrs: &[CellValue::Int64(i)],
            surrogate: Some(Surrogate::new(i as u32)),
            valid_from_ms: i * 10,
            valid_until_ms: OPEN_UPPER,
            kind: RowKind::Live,
        })
        .unwrap();
    }
    let tile = b.build();
    let out = roundtrip(&tile);
    assert_eq!(out.valid_from_ms[0], 100);
    assert_eq!(out.valid_until_ms[0], 500);
    assert_eq!(out.valid_until_ms[1], OPEN_UPPER);
}

#[test]
fn structural_tile_rejects_short_valid_from_ms() {
    let s = schema();
    let tile = make_tile(&s, 10);
    let payload = encode_structural_with_timestamps(&tile, &[0i64; 5], &tile.valid_until_ms);
    let err = decode_sparse_tile(&payload).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn structural_tile_rejects_short_valid_until_ms() {
    let s = schema();
    let tile = make_tile(&s, 10);
    let payload = encode_structural_with_timestamps(&tile, &tile.valid_from_ms, &[OPEN_UPPER; 5]);
    let err = decode_sparse_tile(&payload).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn raw_tile_rejects_mismatched_timestamp_lengths() {
    let s = schema();
    let mut tile = make_tile(&s, 10);
    tile.valid_from_ms.truncate(5);
    let mut payload = vec![CodecTag::Raw.as_byte(), SUPPORTED_PAYLOAD_VERSION];
    payload.extend_from_slice(&zerompk::to_msgpack_vec(&tile).unwrap());
    let err = decode_sparse_tile(&payload).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn structural_with_mbr_rejects_short_and_long_dim_dict_indices() {
    let s = schema();
    let mut tile = make_tile(&s, 2);

    tile.dim_dicts[0].indices = vec![0];
    let short_payload =
        encode_structural_with_timestamps(&tile, &tile.valid_from_ms, &tile.valid_until_ms);
    let err = decode_sparse_tile_with_mbr(&short_payload, TileMBR::new(1, 1)).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));

    tile.dim_dicts[0].indices = vec![0, 0, 0];
    let long_payload =
        encode_structural_with_timestamps(&tile, &tile.valid_from_ms, &tile.valid_until_ms);
    let err = decode_sparse_tile_with_mbr(&long_payload, TileMBR::new(1, 1)).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn structural_with_mbr_rejects_oob_dim_dict_index_in_delta_and_rle() {
    let s = schema();

    let mut delta_tile = make_tile(&s, 2);
    delta_tile.dim_dicts[0] = DimDict {
        values: vec![CoordValue::Int64(10)],
        indices: vec![0, 1],
    };
    let delta_payload = encode_structural_with_timestamps(
        &delta_tile,
        &delta_tile.valid_from_ms,
        &delta_tile.valid_until_ms,
    );
    let err = decode_sparse_tile_with_mbr(&delta_payload, TileMBR::new(1, 1)).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));

    let mut rle_tile = make_tile(&s, 8);
    rle_tile.dim_dicts[0] = DimDict {
        values: vec![CoordValue::Int64(10)],
        indices: vec![2; 8],
    };
    let rle_payload = encode_structural_with_timestamps(
        &rle_tile,
        &rle_tile.valid_from_ms,
        &rle_tile.valid_until_ms,
    );
    let err = decode_sparse_tile_with_mbr(&rle_payload, TileMBR::new(1, 1)).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn structural_without_mbr_rejects_oob_index_on_tombstone_row() {
    let s = schema();
    let mut b = SparseTileBuilder::new(&s);
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1)],
        attrs: &[CellValue::Int64(10)],
        surrogate: Some(Surrogate::new(1)),
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Live,
    })
    .unwrap();
    b.push_row(SparseRow {
        coord: &[CoordValue::Int64(1)],
        attrs: &[],
        surrogate: None,
        valid_from_ms: 0,
        valid_until_ms: OPEN_UPPER,
        kind: RowKind::Tombstone,
    })
    .unwrap();
    let mut tile = b.build();
    tile.dim_dicts[0] = DimDict {
        values: vec![CoordValue::Int64(1)],
        indices: vec![0, 9],
    };
    let payload =
        encode_structural_with_timestamps(&tile, &tile.valid_from_ms, &tile.valid_until_ms);
    let err = decode_sparse_tile(&payload).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}

#[test]
fn raw_tile_rejects_mismatched_dim_dict_len_and_oob_index() {
    let s = schema();
    let base = make_tile(&s, 1);

    let mut short_tile = base.clone();
    short_tile.dim_dicts[0].indices.clear();
    let mut short_payload = vec![CodecTag::Raw.as_byte(), SUPPORTED_PAYLOAD_VERSION];
    short_payload.extend_from_slice(&zerompk::to_msgpack_vec(&short_tile).unwrap());
    let err = decode_sparse_tile_with_mbr(&short_payload, base.mbr.clone()).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));

    let mut oob_tile = base;
    oob_tile.dim_dicts[0] = DimDict {
        values: Vec::new(),
        indices: vec![0],
    };
    let mut oob_payload = vec![CodecTag::Raw.as_byte(), SUPPORTED_PAYLOAD_VERSION];
    oob_payload.extend_from_slice(&zerompk::to_msgpack_vec(&oob_tile).unwrap());
    let err = decode_sparse_tile_with_mbr(&oob_payload, TileMBR::new(1, 1)).unwrap_err();
    assert!(matches!(err, ArrayError::SegmentCorruption { .. }));
}
