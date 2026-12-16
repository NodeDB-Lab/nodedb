// SPDX-License-Identifier: Apache-2.0

use nodedb_codec::{ColumnCodec, ResolvedColumnCodec};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use super::decode_block;
use super::super::segment_reader::SegmentReader;
use super::super::types::DecodedColumn;
use crate::error::ColumnarError;
use crate::format::BlockLayout;
use crate::memtable::ColumnarMemtable;
use crate::predicate::ScanPredicate;
use crate::test_support::test_memory;
use crate::writer::{PROFILE_PLAIN, SegmentWriter};

fn block_with_validity(bitmap_byte: u8, payload: &[u8]) -> Vec<u8> {
    let mut block = Vec::with_capacity(1 + payload.len());
    block.push(bitmap_byte);
    block.extend_from_slice(payload);
    block
}

#[test]
fn varlen_offset_table_range_must_fit_payload() {
    let mut result = DecodedColumn::Binary {
        data: Vec::new(),
        offsets: Vec::new(),
        valid: Vec::new(),
    };
    // One validity byte, then an offset-table length larger than the
    // remaining payload. The decoder must reject it before slicing.
    let block = [0x01, 0xff, 0xff, 0xff, 0x7f];
    assert!(matches!(
        decode_block(
            &mut result,
            &block,
            BlockLayout::VarLen,
            ResolvedColumnCodec::FsstLz4,
            1,
            None,
        ),
        Err(ColumnarError::TruncatedSegment { .. })
    ));
}

#[test]
fn int64_block_rejects_length_mismatch() {
    let payload = nodedb_codec::encode_i64_pipeline(&[10, 20], ColumnCodec::DeltaFastLanesLz4)
        .expect("encode i64");
    let block = block_with_validity(0x0f, &payload);
    for row_count in [4, 1] {
        let mut result = DecodedColumn::Int64 {
            values: Vec::new(),
            valid: Vec::new(),
        };
        assert!(matches!(
            decode_block(
                &mut result,
                &block,
                BlockLayout::Int64,
                ResolvedColumnCodec::DeltaFastLanesLz4,
                row_count,
                None,
            ),
            Err(ColumnarError::Corruption { .. })
        ));
    }
}

#[test]
fn float64_block_rejects_length_mismatch() {
    let payload = nodedb_codec::encode_f64_pipeline(&[1.5, 2.5], ColumnCodec::AlpFastLanesLz4)
        .expect("encode f64");
    let block = block_with_validity(0x0f, &payload);
    for row_count in [4, 1] {
        let mut result = DecodedColumn::Float64 {
            values: Vec::new(),
            valid: Vec::new(),
        };
        assert!(matches!(
            decode_block(
                &mut result,
                &block,
                BlockLayout::Float64,
                ResolvedColumnCodec::AlpFastLanesLz4,
                row_count,
                None,
            ),
            Err(ColumnarError::Corruption { .. })
        ));
    }
}

#[test]
fn dict_ids_block_rejects_length_mismatch_and_out_of_range_ids() {
    let dict = ["a".to_string()];
    let len_payload = nodedb_codec::encode_i64_pipeline(&[0, 0], ColumnCodec::DeltaFastLanesLz4)
        .expect("encode dict ids");
    let len_block = block_with_validity(0x0f, &len_payload);
    for row_count in [4, 1] {
        let mut result = DecodedColumn::DictEncoded {
            ids: Vec::new(),
            dictionary: Vec::new(),
            valid: Vec::new(),
        };
        assert!(matches!(
            decode_block(
                &mut result,
                &len_block,
                BlockLayout::DictIds,
                ResolvedColumnCodec::DeltaFastLanesLz4,
                row_count,
                Some(&dict),
            ),
            Err(ColumnarError::Corruption { .. })
        ));
    }

    for bad_id in [-1i64, i64::from(u32::MAX) + 1] {
        let payload = nodedb_codec::encode_i64_pipeline(&[bad_id], ColumnCodec::DeltaFastLanesLz4)
            .expect("encode out-of-range dict id");
        let block = block_with_validity(0x01, &payload);
        let mut result = DecodedColumn::DictEncoded {
            ids: Vec::new(),
            dictionary: Vec::new(),
            valid: Vec::new(),
        };
        assert!(matches!(
            decode_block(
                &mut result,
                &block,
                BlockLayout::DictIds,
                ResolvedColumnCodec::DeltaFastLanesLz4,
                1,
                Some(&dict),
            ),
            Err(ColumnarError::Corruption { .. })
        ));
    }
}

fn write_test_segment(rows: usize) -> Vec<u8> {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
        ColumnDef::nullable("score", ColumnType::Float64),
    ])
    .expect("valid");

    let mut mt = ColumnarMemtable::new(&schema);
    for i in 0..rows {
        mt.append_row(&[
            Value::Integer(i as i64),
            Value::String(format!("user_{i}")),
            if i % 5 == 0 {
                Value::Null
            } else {
                Value::Float(i as f64 * 0.5)
            },
        ])
        .expect("append");
    }

    let (schema, columns, row_count) = mt.drain();
    SegmentWriter::new(PROFILE_PLAIN, test_memory())
        .write_segment(&schema, &columns, row_count, None)
        .expect("write")
}

// ── ResolvedColumnCodec reader tests ──────────────────────────────────────

/// The `ResolvedColumnCodec` type statically excludes `Auto` (discriminant 0).
///
/// This test verifies the compile-time guarantee by confirming:
/// 1. Serializing any `ResolvedColumnCodec` value never produces byte 0 (Auto discriminant).
/// 2. The msgpack deserialization of a byte-0 value as `ResolvedColumnCodec` fails.
///
/// Together these ensure that `Auto` can never appear in a segment footer,
/// because `ResolvedColumnCodec` cannot represent it.
#[test]
fn resolved_codec_never_serializes_as_auto_discriminant() {
    let all_concrete = [
        ResolvedColumnCodec::AlpFastLanesLz4,
        ResolvedColumnCodec::AlpRdLz4,
        ResolvedColumnCodec::PcodecLz4,
        ResolvedColumnCodec::DeltaFastLanesLz4,
        ResolvedColumnCodec::FastLanesLz4,
        ResolvedColumnCodec::FsstLz4,
        ResolvedColumnCodec::AlpFastLanesRans,
        ResolvedColumnCodec::DeltaFastLanesRans,
        ResolvedColumnCodec::FsstRans,
        ResolvedColumnCodec::Gorilla,
        ResolvedColumnCodec::DoubleDelta,
        ResolvedColumnCodec::Delta,
        ResolvedColumnCodec::Lz4,
        ResolvedColumnCodec::Zstd,
        ResolvedColumnCodec::Raw,
    ];

    for codec in all_concrete {
        let bytes = zerompk::to_msgpack_vec(&codec).expect("serialize");
        // The msgpack c_enum for small integers uses a fixint byte.
        // Byte 0 is the Auto discriminant — none of the resolved variants
        // should serialize to it.
        assert!(
            !bytes.contains(&0u8) || bytes.len() > 1,
            "codec {codec} serialized to bytes containing 0: {bytes:?}"
        );
        // More precisely: the last byte (discriminant byte) must not be 0.
        let disc = *bytes.last().unwrap();
        assert_ne!(disc, 0u8, "codec {codec} has discriminant byte 0 (Auto)");
    }

    // Attempt to deserialize byte 0 as ResolvedColumnCodec — must fail.
    // Encode byte 0 as a msgpack fixint (0x00 = msgpack positive fixint 0).
    let auto_byte: &[u8] = &[0x00];
    let result: Result<ResolvedColumnCodec, _> = zerompk::from_msgpack(auto_byte);
    assert!(
        result.is_err(),
        "deserializing byte 0 as ResolvedColumnCodec must fail (Auto is not a valid variant)"
    );
}

#[test]
fn read_int64_column() {
    let segment = write_test_segment(100);
    let reader = SegmentReader::open(&segment).expect("open");

    assert_eq!(reader.row_count(), 100);
    assert_eq!(reader.column_count(), 3);

    let col = reader.read_column(0).expect("read id column");
    match col {
        DecodedColumn::Int64 { values, valid } => {
            assert_eq!(values.len(), 100);
            assert_eq!(valid.len(), 100);
            assert_eq!(values[0], 0);
            assert_eq!(values[99], 99);
            assert!(valid.iter().all(|&v| v)); // No nulls in id.
        }
        _ => panic!("expected Int64"),
    }
}

#[test]
fn read_string_column() {
    let segment = write_test_segment(50);
    let reader = SegmentReader::open(&segment).expect("open");

    let col = reader.read_column(1).expect("read name column");
    match col {
        DecodedColumn::Binary {
            data,
            offsets,
            valid,
        } => {
            assert_eq!(valid.len(), 50);
            assert!(valid.iter().all(|&v| v));
            // Check first row.
            let start = offsets[0] as usize;
            let end = offsets[1] as usize;
            let first = std::str::from_utf8(&data[start..end]).expect("utf8");
            assert_eq!(first, "user_0");
            // Check last row.
            let start = offsets[49] as usize;
            let end = offsets[50] as usize;
            let last = std::str::from_utf8(&data[start..end]).expect("utf8");
            assert_eq!(last, "user_49");
        }
        _ => panic!("expected Binary (string)"),
    }
}

#[test]
fn read_float64_with_nulls() {
    let segment = write_test_segment(100);
    let reader = SegmentReader::open(&segment).expect("open");

    let col = reader.read_column(2).expect("read score column");
    // Score column uses AlpFastLanesLz4 → decoded as Float64.
    let (values, valid) = match &col {
        DecodedColumn::Float64 { values, valid } => (values.as_slice(), valid.as_slice()),
        other => panic!("expected Float64, got {other:?}"),
    };

    // Float64 column: every 5th row is null (rows 0,5,10,...,95 = 20 nulls).
    assert_eq!(valid.len(), 100);
    let null_count = valid.iter().filter(|&&v| !v).count();
    assert_eq!(null_count, 20);

    // Row 1: score = 1 * 0.5 = 0.5
    assert!(valid[1]);
    assert!((values[1] - 0.5).abs() < 0.001);
}

#[test]
fn predicate_pushdown_skips_blocks() {
    // Create a segment with multiple blocks (> 1024 rows).
    let segment = write_test_segment(2500);
    let reader = SegmentReader::open(&segment).expect("open");

    // id column has 3 blocks: [0..1023], [1024..2047], [2048..2499].
    let footer = reader.footer();
    assert_eq!(footer.columns[0].block_count, 3);

    // Predicate: id > 2100 → should skip blocks 0 and 1.
    let pred = ScanPredicate::gt(0, 2100.0);
    let col = reader
        .read_column_filtered(0, &[pred])
        .expect("filtered read");

    match col {
        DecodedColumn::Int64 { values, valid } => {
            assert_eq!(values.len(), 2500);
            // Blocks 0 and 1 should be null-filled (skipped).
            assert!(!valid[0]); // Block 0 row 0: skipped.
            assert!(!valid[1023]); // Block 0 last row: skipped.
            assert!(!valid[1024]); // Block 1 first row: skipped.
            assert!(!valid[2047]); // Block 1 last row: skipped.
            // Block 2 should be present.
            assert!(valid[2048]); // Block 2 first row: present.
            assert_eq!(values[2048], 2048);
            assert!(valid[2499]);
            assert_eq!(values[2499], 2499);
        }
        _ => panic!("expected Int64"),
    }
}

#[test]
fn read_multiple_columns() {
    let segment = write_test_segment(50);
    let reader = SegmentReader::open(&segment).expect("open");

    let cols = reader.read_columns(&[0, 2], &[]).expect("read multi");
    assert_eq!(cols.len(), 2);

    // Column 0 (id): Int64.
    match &cols[0] {
        DecodedColumn::Int64 { values, .. } => {
            assert_eq!(values.len(), 50);
        }
        _ => panic!("expected Int64 for id"),
    }
}

#[test]
fn column_out_of_range() {
    let segment = write_test_segment(10);
    let reader = SegmentReader::open(&segment).expect("open");
    assert!(matches!(
        reader.read_column(99),
        Err(ColumnarError::ColumnOutOfRange { index: 99, .. })
    ));
}

#[test]
fn write_read_roundtrip_multi_block() {
    let segment = write_test_segment(3000);
    let reader = SegmentReader::open(&segment).expect("open");

    let col = reader.read_column(0).expect("read id");
    match col {
        DecodedColumn::Int64 { values, valid } => {
            assert_eq!(values.len(), 3000);
            for i in 0..3000 {
                assert!(valid[i], "row {i} should be valid");
                assert_eq!(values[i], i as i64, "row {i} value mismatch");
            }
        }
        _ => panic!("expected Int64"),
    }
}

#[test]
fn string_predicate_pushdown_skips_blocks() {
    // Two-block segment:
    //   Block 0 (1024 rows): "aaaa_NNNN" → lexicographic range [aaaa_0000, aaaa_1023]
    //   Block 1 (476 rows):  "zzzz_NNNN" → range [zzzz_1024, zzzz_1499]
    let schema =
        ColumnarSchema::new(vec![ColumnDef::required("tag", ColumnType::String)]).expect("valid");

    let mut mt = ColumnarMemtable::new(&schema);
    for i in 0..1024usize {
        mt.append_row(&[Value::String(format!("aaaa_{i:04}"))])
            .expect("append");
    }
    for i in 1024..1500usize {
        mt.append_row(&[Value::String(format!("zzzz_{i}"))])
            .expect("append");
    }

    let (schema, columns, row_count) = mt.drain();
    let segment = SegmentWriter::new(PROFILE_PLAIN, test_memory())
        .write_segment(&schema, &columns, row_count, None)
        .expect("write");

    let reader = SegmentReader::open(&segment).expect("open");
    let footer = reader.footer();

    // Confirm zone maps are populated on both blocks.
    let b0 = &footer.columns[0].block_stats[0];
    let b1 = &footer.columns[0].block_stats[1];
    assert!(b0.str_min.is_some(), "block 0 str_min missing");
    assert!(b1.str_min.is_some(), "block 1 str_min missing");

    // Predicate: tag >= "zzzz_0" → block 0 max ≈ "aaaa_..." < "zzzz_0" → skip block 0.
    let pred = ScanPredicate::str_gte(0, "zzzz_0");
    assert!(pred.can_skip_block(b0), "block 0 should be skippable");
    assert!(!pred.can_skip_block(b1), "block 1 should not be skipped");

    // End-to-end read: block 0 should be null-filled, block 1 decoded.
    let col = reader
        .read_column_filtered(0, &[pred])
        .expect("filtered read");
    match col {
        DecodedColumn::Binary { valid, .. } => {
            assert_eq!(valid.len(), 1500);
            // Block 0 (rows 0..1024) null-filled.
            assert!(!valid[0], "row 0 should be null-filled (skipped block)");
            assert!(!valid[1023], "row 1023 should be null-filled");
            // Block 1 (rows 1024..1500) present.
            assert!(valid[1024], "row 1024 should be valid");
            assert!(valid[1499], "row 1499 should be valid");
        }
        _ => panic!("expected Binary for string column"),
    }
}

/// Write a segment from a memtable that has been dict-encoded, then read back
/// and verify the dictionary and IDs match the original values.
#[test]
fn dict_encoded_roundtrip() {
    use crate::memtable::{ColumnData, DICT_ENCODE_MAX_CARDINALITY};

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("qtype", ColumnType::String),
    ])
    .expect("valid");

    let qtypes = ["A", "AAAA", "MX", "NS", "SOA", "CNAME", "PTR", "TXT"];
    let mut mt = ColumnarMemtable::new(&schema);
    for (i, &q) in qtypes.iter().cycle().take(100).enumerate() {
        mt.append_row(&[Value::Integer(i as i64), Value::String(q.into())])
            .expect("append");
    }

    // Convert low-cardinality string column to dict-encoded.
    mt.try_dict_encode_columns(DICT_ENCODE_MAX_CARDINALITY);

    // Verify it converted.
    assert!(matches!(mt.columns()[1], ColumnData::DictEncoded { .. }));

    let (schema, columns, row_count) = mt.drain();
    let segment = SegmentWriter::new(PROFILE_PLAIN, test_memory())
        .write_segment(&schema, &columns, row_count, None)
        .expect("write segment");

    // Read back.
    let reader = SegmentReader::open(&segment).expect("open");
    assert_eq!(reader.row_count(), 100);

    // The footer should record the dictionary.
    let dict_in_meta = reader.footer().columns[1].dictionary.as_deref();
    assert!(dict_in_meta.is_some(), "dictionary should be in ColumnMeta");
    let meta_dict = dict_in_meta.expect("present");
    assert_eq!(meta_dict.len(), 8, "8 distinct qtypes");

    // Read the qtype column — should come back as DictEncoded.
    let col = reader.read_column(1).expect("read qtype column");
    match col {
        DecodedColumn::DictEncoded {
            ids,
            dictionary,
            valid,
        } => {
            assert_eq!(ids.len(), 100);
            assert_eq!(valid.len(), 100);
            assert!(valid.iter().all(|&v| v));
            assert_eq!(dictionary.len(), 8);

            // Verify round-trip: each row's ID resolves to the original qtype.
            for (i, &q) in qtypes.iter().cycle().take(100).enumerate() {
                let resolved = &dictionary[ids[i] as usize];
                assert_eq!(resolved, q, "row {i}: expected {q}, got {resolved}");
            }
        }
        _ => panic!("expected DictEncoded, got {col:?}"),
    }
}

/// Dict-encoded column with nulls must decode with valid=false for null rows.
#[test]
fn dict_encoded_roundtrip_with_nulls() {
    use crate::memtable::DICT_ENCODE_MAX_CARDINALITY;

    let schema = ColumnarSchema::new(vec![ColumnDef::nullable("rcode", ColumnType::String)])
        .expect("valid");

    let mut mt = ColumnarMemtable::new(&schema);
    mt.append_row(&[Value::String("NOERROR".into())])
        .expect("append");
    mt.append_row(&[Value::Null]).expect("null");
    mt.append_row(&[Value::String("NXDOMAIN".into())])
        .expect("append");
    mt.append_row(&[Value::Null]).expect("null");
    mt.append_row(&[Value::String("SERVFAIL".into())])
        .expect("append");

    mt.try_dict_encode_columns(DICT_ENCODE_MAX_CARDINALITY);

    let (schema, columns, row_count) = mt.drain();
    let segment = SegmentWriter::new(PROFILE_PLAIN, test_memory())
        .write_segment(&schema, &columns, row_count, None)
        .expect("write");

    let reader = SegmentReader::open(&segment).expect("open");
    let col = reader.read_column(0).expect("read");

    match col {
        DecodedColumn::DictEncoded {
            ids,
            dictionary,
            valid,
        } => {
            assert_eq!(ids.len(), 5);
            assert!(valid[0]);
            assert!(!valid[1]); // Null.
            assert!(valid[2]);
            assert!(!valid[3]); // Null.
            assert!(valid[4]);
            assert_eq!(dictionary.len(), 3);

            assert_eq!(&dictionary[ids[0] as usize], "NOERROR");
            assert_eq!(&dictionary[ids[2] as usize], "NXDOMAIN");
            assert_eq!(&dictionary[ids[4] as usize], "SERVFAIL");
        }
        _ => panic!("expected DictEncoded"),
    }
}
