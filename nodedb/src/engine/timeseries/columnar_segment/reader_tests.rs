use nodedb_types::timeseries::{PartitionMeta, PartitionState};
use tempfile::TempDir;

use super::super::super::columnar_memtable::{
    ColumnValue, ColumnarDrainResult, ColumnarMemtable, ColumnarMemtableConfig, TimeKind,
};
use super::super::super::sparse_index::BlockPredicate;
use super::super::test_partition::write_ramp_partition;
use super::super::writer::ColumnarSegmentWriter;
use super::*;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

/// A batched read hands over a file's on-disk bytes. An encrypted file
/// decodes with the key, and the same bytes do not decode without it.
#[test]
fn column_file_bytes_decrypt_with_the_segment_key() {
    let kek = WalEncryptionKey::from_bytes(&[0x42u8; 32]).expect("key");
    let dir = TempDir::new().expect("tempdir");
    let mut memtable = ColumnarMemtable::new_metric(ColumnarMemtableConfig::default());
    for i in 0..10 {
        memtable
            .ingest_row(
                1,
                &[ColumnValue::Timestamp(1_000 + i), ColumnValue::Float64(1.0)],
            )
            .expect("row");
    }
    ColumnarSegmentWriter::new(dir.path())
        .write_partition("ts-enc", &memtable.drain().view(), 0, 1, Some(&kek))
        .expect("write");
    let part = dir.path().join("ts-enc");
    let raw = std::fs::read(part.join(column_file_name("value"))).expect("read file");
    let codec = ColumnarSegmentReader::read_meta(&part, Some(&kek))
        .expect("meta")
        .column_stats
        .get("value")
        .map(|stats| stats.codec);

    let column = ColumnarSegmentReader::decode_column_from_bytes(
        &part,
        "value",
        ColumnType::Float64,
        codec,
        &raw,
        Some(&kek),
    )
    .expect("decodes with the key");

    assert_eq!(column.len(), 10);
    assert!(
        ColumnarSegmentReader::decode_column_from_bytes(
            &part,
            "value",
            ColumnType::Float64,
            codec,
            &raw,
            None,
        )
        .is_err()
    );
}

/// Columns of unequal length refuse the read. The RESTORE decode indexes
/// every column by a row of the first, which panics on a short column.
#[test]
fn read_columns_refuses_columns_of_unequal_length() {
    let dir = TempDir::new().expect("tempdir");
    let full = write_ramp_partition(dir.path(), "ts-full", 10);
    let short = write_ramp_partition(dir.path(), "ts-short", 3);
    std::fs::copy(
        short.join(column_file_name("value")),
        full.join(column_file_name("value")),
    )
    .expect("swap column");
    let schema = ColumnarSegmentReader::read_schema(&full, None).expect("schema");

    let result = ColumnarSegmentReader::read_columns(&full, &schema.columns, None);

    assert!(matches!(result, Err(SegmentError::Corrupt(_))));
}

fn test_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 10 * 1024 * 1024,
        hard_memory_limit: 20 * 1024 * 1024,
        max_tag_cardinality: 1000,
    }
}

fn test_kek() -> WalEncryptionKey {
    WalEncryptionKey::from_bytes(&[0x42u8; 32]).unwrap()
}

fn build_simple_drain() -> (
    TempDir,
    crate::engine::timeseries::columnar_memtable::ColumnarDrainResult,
) {
    let tmp = TempDir::new().unwrap();
    let mut mt = ColumnarMemtable::new_metric(test_config());
    for i in 0..100 {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_000_000 + i * 1000),
                ColumnValue::Float64(i as f64 * 2.0),
            ],
        )
        .unwrap();
    }
    (tmp, mt.drain())
}

#[test]
fn column_projection() {
    let tmp = TempDir::new().unwrap();
    let writer = ColumnarSegmentWriter::new(tmp.path());

    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("value".into(), ColumnType::Float64),
            ("extra".into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![ColumnCodec::Auto; 3],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());
    for i in 0..20 {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(i * 100),
                ColumnValue::Float64(i as f64),
                ColumnValue::Int64(i * 10),
            ],
        )
        .unwrap();
    }
    let drain = mt.drain();
    let meta = writer
        .write_partition("ts-proj", &drain.view(), 86_400_000, 0, None)
        .unwrap();

    assert!(matches!(
        meta.column_stats["extra"].codec,
        ResolvedColumnCodec::Delta | ResolvedColumnCodec::DoubleDelta
    ));

    let part_dir = tmp.path().join("ts-proj");
    let projected = ColumnarSegmentReader::read_columns(
        &part_dir,
        &[
            ("timestamp".into(), MILLIS),
            ("value".into(), ColumnType::Float64),
        ],
        None,
    )
    .unwrap();
    assert_eq!(projected.len(), 2);
    assert_eq!(projected[0].len(), 20);
    assert_eq!(projected[1].len(), 20);
}

#[test]
fn sparse_index_time_range_query() {
    let tmp = TempDir::new().unwrap();
    let writer = ColumnarSegmentWriter::new(tmp.path());

    let mut mt = ColumnarMemtable::new_metric(test_config());
    for i in 0..5000 {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_700_000_000_000 + i * 1000),
                ColumnValue::Float64(i as f64),
            ],
        )
        .unwrap();
    }
    let drain = mt.drain();
    writer
        .write_partition("ts-range", &drain.view(), 86_400_000, 0, None)
        .unwrap();

    let part_dir = tmp.path().join("ts-range");
    let sparse = ColumnarSegmentReader::read_sparse_index(&part_dir, None).unwrap();

    assert_eq!(sparse.block_count(), 5);

    let start = 1_700_000_000_000 + 2000 * 1000;
    let end = 1_700_000_000_000 + 3000 * 1000;
    let matching = sparse.blocks_in_time_range(start, end);
    assert!(matching.len() < 5, "should skip at least 1 block");
    assert!(!matching.is_empty());
}

#[test]
fn sparse_index_predicate_pushdown() {
    let tmp = TempDir::new().unwrap();
    let writer = ColumnarSegmentWriter::new(tmp.path());

    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("cpu".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![ColumnCodec::Auto; 2],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());
    for i in 0..2048 {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_700_000_000_000 + i as i64 * 1000),
                ColumnValue::Float64(if i < 1024 {
                    (i % 50) as f64
                } else {
                    50.0 + (i % 50) as f64
                }),
            ],
        )
        .unwrap();
    }
    let drain = mt.drain();
    writer
        .write_partition("ts-pred", &drain.view(), 86_400_000, 0, None)
        .unwrap();

    let part_dir = tmp.path().join("ts-pred");
    let sparse = ColumnarSegmentReader::read_sparse_index(&part_dir, None).unwrap();

    use crate::engine::timeseries::sparse_index::BlockPredicate;
    let preds = vec![BlockPredicate::GreaterThan {
        column_idx: 1,
        threshold: 60.0,
    }];
    let matching = sparse.filter_blocks(i64::MIN, i64::MAX, &preds);
    assert_eq!(matching, vec![1]);
}

#[test]
fn metadata_only_queries() {
    let tmp = TempDir::new().unwrap();
    let writer = ColumnarSegmentWriter::new(tmp.path());

    let mut mt = ColumnarMemtable::new_metric(test_config());
    for i in 0..1000 {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_700_000_000_000 + i * 10_000),
                ColumnValue::Float64(42.0 + i as f64 * 0.1),
            ],
        )
        .unwrap();
    }
    let drain = mt.drain();
    writer
        .write_partition("ts-meta", &drain.view(), 86_400_000, 0, None)
        .unwrap();

    let part_dir = tmp.path().join("ts-meta");

    let count = ColumnarSegmentReader::metadata_row_count(&part_dir, None).unwrap();
    assert_eq!(count, 1000);

    let (min_ts, max_ts) = ColumnarSegmentReader::metadata_ts_range(&part_dir, None).unwrap();
    assert_eq!(min_ts, 1_700_000_000_000);
    assert_eq!(max_ts, 1_700_000_000_000 + 999 * 10_000);

    let stats = ColumnarSegmentReader::metadata_column_stats(&part_dir, "value", None)
        .unwrap()
        .unwrap();
    assert_eq!(stats.count, 1000);
    assert!(stats.min.unwrap() < 43.0);
    assert!(stats.max.unwrap() > 140.0);

    use crate::engine::timeseries::sparse_index::BlockPredicate;
    let pred = BlockPredicate::GreaterThan {
        column_idx: 0,
        threshold: 200.0,
    };
    let might =
        ColumnarSegmentReader::metadata_might_match(&part_dir, "value", &pred, None).unwrap();
    assert!(!might);

    let pred2 = BlockPredicate::GreaterThan {
        column_idx: 0,
        threshold: 50.0,
    };
    let might2 =
        ColumnarSegmentReader::metadata_might_match(&part_dir, "value", &pred2, None).unwrap();
    assert!(might2);
}

/// The writer writes a sparse index for every partition. A partition
/// without one is refused, never read as unindexed.
#[test]
fn a_partition_without_a_sparse_index_is_refused() {
    let tmp = TempDir::new().unwrap();
    let part_dir = tmp.path().join("ts-no-index");
    std::fs::create_dir_all(&part_dir).unwrap();
    std::fs::write(
        part_dir.join("partition.meta"),
        sonic_rs::to_vec(&PartitionMeta {
            min_ts: 0,
            max_ts: 100,
            row_count: 10,
            size_bytes: 100,
            schema_version: 1,
            state: PartitionState::Sealed,
            interval_ms: 86_400_000,
            last_flushed_wal_lsn: 0,
            column_stats: std::collections::HashMap::new(),
            max_system_ts: 0,
            ended_at: None,
        })
        .unwrap(),
    )
    .unwrap();

    assert!(matches!(
        ColumnarSegmentReader::read_sparse_index(&part_dir, None),
        Err(SegmentError::Io(_))
    ));
}

/// A corrupt meta is an error, even though `schema.json` names a codec.
/// A meta that is absent falls to `schema.json`.
#[test]
fn read_columns_refuses_a_corrupt_meta_and_reads_without_one() {
    let (tmp, drain) = build_simple_drain();
    let writer = ColumnarSegmentWriter::new(tmp.path());
    writer
        .write_partition("ts-meta", &drain.view(), 86_400_000, 0, None)
        .unwrap();
    let part_dir = tmp.path().join("ts-meta");
    let requested = [("value".to_string(), ColumnType::Float64)];
    let meta_path = part_dir.join("partition.meta");

    std::fs::write(&meta_path, b"not a meta").unwrap();
    assert!(ColumnarSegmentReader::read_columns(&part_dir, &requested, None).is_err());

    std::fs::remove_file(&meta_path).unwrap();
    let columns = ColumnarSegmentReader::read_columns(&part_dir, &requested, None)
        .expect("schema.json names the codec");
    assert_eq!(columns[0].len(), 100);
}

/// A meta that records no codec for a column refuses the read instead of
/// guessing a default codec.
#[test]
fn a_column_the_meta_names_no_codec_for_is_refused() {
    let (tmp, drain) = build_simple_drain();
    let writer = ColumnarSegmentWriter::new(tmp.path());
    let mut meta = writer
        .write_partition("ts-no-codec", &drain.view(), 86_400_000, 0, None)
        .unwrap();
    let part_dir = tmp.path().join("ts-no-codec");
    meta.column_stats.clear();
    super::super::writer::write_partition_meta(&part_dir, &meta, None).unwrap();

    assert!(matches!(
        ColumnarSegmentReader::read_column(&part_dir, "value", ColumnType::Float64, None),
        Err(SegmentError::Corrupt(_))
    ));
}

#[test]
fn columnar_segment_refuses_plaintext_with_kek() {
    let (tmp, drain) = build_simple_drain();
    let writer = ColumnarSegmentWriter::new(tmp.path());
    // Write WITHOUT encryption.
    writer
        .write_partition("plain-part", &drain.view(), 86_400_000, 1, None)
        .unwrap();

    let part_dir = tmp.path().join("plain-part");
    let kek = test_kek();

    // Reading with a KEK must fail with UnexpectedPlaintext.
    let err = ColumnarSegmentReader::read_meta(&part_dir, Some(&kek)).unwrap_err();
    assert!(
        matches!(err, SegmentError::UnexpectedPlaintext),
        "expected UnexpectedPlaintext, got {err:?}"
    );
}

#[test]
fn columnar_segment_refuses_encrypted_without_kek() {
    let kek = test_kek();
    let (tmp, drain) = build_simple_drain();
    let writer = ColumnarSegmentWriter::new(tmp.path());
    writer
        .write_partition("enc-part2", &drain.view(), 86_400_000, 1, Some(&kek))
        .unwrap();

    let part_dir = tmp.path().join("enc-part2");

    // Reading WITHOUT a KEK must fail with MissingKek.
    let err = ColumnarSegmentReader::read_meta(&part_dir, None).unwrap_err();
    assert!(
        matches!(err, SegmentError::MissingKek),
        "expected MissingKek, got {err:?}"
    );
}

#[test]
fn columnar_segment_tampered_ciphertext_rejected() {
    let kek = test_kek();
    let (tmp, drain) = build_simple_drain();
    let writer = ColumnarSegmentWriter::new(tmp.path());
    writer
        .write_partition("tamper-part", &drain.view(), 86_400_000, 1, Some(&kek))
        .unwrap();

    let part_dir = tmp.path().join("tamper-part");
    let col_path = part_dir.join(column_file_name("timestamp"));
    let mut bytes = std::fs::read(&col_path).unwrap();
    // Flip a byte inside ciphertext after the current envelope preamble.
    bytes[nodedb_wal::crypto::SEGMENT_ENVELOPE_PREAMBLE_SIZE + 2] ^= 0xFF;
    std::fs::write(&col_path, &bytes).unwrap();

    let err =
        ColumnarSegmentReader::read_column(&part_dir, "timestamp", MILLIS, Some(&kek)).unwrap_err();
    assert!(
        matches!(err, SegmentError::DecryptionFailed(_)),
        "expected DecryptionFailed, got {err:?}"
    );
}

#[test]
fn mmap_integer_parsers_accept_unaligned_little_endian_subslices() {
    let mut i64_fixture = vec![0xFF];
    i64_fixture.extend_from_slice(&(-7i64).to_le_bytes());
    i64_fixture.extend_from_slice(&(i64::MAX).to_le_bytes());
    assert_eq!(
        ColumnarSegmentReader::mmap_as_i64(&i64_fixture[1..]).unwrap(),
        vec![-7, i64::MAX]
    );

    let mut u32_fixture = vec![0xFF];
    u32_fixture.extend_from_slice(&0x0102_0304u32.to_le_bytes());
    u32_fixture.extend_from_slice(&u32::MAX.to_le_bytes());
    assert_eq!(
        ColumnarSegmentReader::mmap_as_u32(&u32_fixture[1..]).unwrap(),
        vec![0x0102_0304, u32::MAX]
    );
}

#[test]
fn read_column_blocks_propagates_corrupt_skipped_block_error() {
    let tmp = TempDir::new().unwrap();
    let part_dir = tmp.path().join("corrupt-skip");
    std::fs::create_dir_all(&part_dir).unwrap();

    // Valid 2-block FastLanes payload (2048 values): skipping block 0 returns block 1.
    let vals: Vec<i64> = (0..2048).collect();
    let fl = nodedb_codec::fastlanes::encode(&vals).unwrap();
    let lz4_ok = nodedb_codec::encode_bytes_pipeline(&fl, ColumnCodec::Lz4).unwrap();
    let file_ok = validity::frame(None, &lz4_ok).unwrap();
    std::fs::write(part_dir.join(column_file_name("ts")), file_ok).unwrap();
    let (data, ranges) = ColumnarSegmentReader::read_column_blocks(
        &part_dir,
        "ts",
        ColumnType::Int64,
        Some(ResolvedColumnCodec::FastLanesLz4),
        &[1],
        None,
    )
    .expect("valid block 1 read");
    assert_eq!(ranges, vec![(0, 1024)]);
    assert_eq!(data.len(), 1024);

    // Truncated block 0 must return SegmentError::Io rather than silently stopping.
    let mut fl_bad = fl;
    fl_bad.truncate(20);
    let lz4_bad = nodedb_codec::encode_bytes_pipeline(&fl_bad, ColumnCodec::Lz4).unwrap();
    let file_bad = validity::frame(None, &lz4_bad).unwrap();
    std::fs::write(part_dir.join(column_file_name("ts")), file_bad).unwrap();

    let err = ColumnarSegmentReader::read_column_blocks(
        &part_dir,
        "ts",
        ColumnType::Int64,
        Some(ResolvedColumnCodec::FastLanesLz4),
        &[1],
        None,
    )
    .expect_err("corrupt skipped block must error");
    assert!(
        matches!(err, SegmentError::Io(_)),
        "expected SegmentError::Io, got {err:?}"
    );
}

#[test]
fn mmap_integer_parsers_reject_partial_little_endian_words() {
    assert!(ColumnarSegmentReader::mmap_as_i64(&[0; 7]).is_err());
    assert!(ColumnarSegmentReader::mmap_as_u32(&[0; 3]).is_err());
}

/// A column of 3 blocks: row `i` holds `i`, and every third row is NULL.
fn drain_with_nulls(rows: i64) -> ColumnarDrainResult {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("n".into(), ColumnType::Int64),
            ("f".into(), ColumnType::Float64),
            ("at".into(), MILLIS),
            ("all_null".into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![ColumnCodec::Auto; 5],
    };
    let mut mt = ColumnarMemtable::new(schema, test_config());
    for i in 0..rows {
        let or_null = |value: ColumnValue| if i % 3 == 0 { ColumnValue::Null } else { value };
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_000 + i),
                or_null(ColumnValue::Int64(i)),
                or_null(ColumnValue::Float64(i as f64)),
                or_null(ColumnValue::Timestamp(i)),
                ColumnValue::Null,
            ],
        )
        .expect("row");
    }
    mt.drain()
}

/// A flushed number, float and time column reads each NULL cell back NULL,
/// whole and block by block, with and without the segment key. Rejects
/// `Some(0)`, the raw value under a NULL cell.
///
/// Mutation: write `validity::frame(None, ..)` in `encode_column`.
#[test]
fn null_cells_survive_a_partition_file() {
    const ROWS: i64 = 2_500;
    for kek in [None, Some(test_kek())] {
        let tmp = TempDir::new().unwrap();
        ColumnarSegmentWriter::new(tmp.path())
            .write_partition("nulls", &drain_with_nulls(ROWS).view(), 0, 1, kek.as_ref())
            .unwrap();
        let part = tmp.path().join("nulls");
        for (name, ty) in [
            ("n", ColumnType::Int64),
            ("f", ColumnType::Float64),
            ("at", MILLIS),
        ] {
            let whole = ColumnarSegmentReader::read_column(&part, name, ty, kek.as_ref()).unwrap();
            assert_eq!(whole.len(), ROWS as usize);
            for row in 0..whole.len() {
                assert_eq!(whole.is_null(row), row % 3 == 0, "column {name} row {row}");
            }
        }
    }
}

/// A read of chosen FastLanes blocks takes the NULL flags of those blocks.
/// Rejects the flags of block 0 on the rows of block 1: row 1024 is present,
/// since `1024 % 3 == 1`, and row 0 is NULL.
///
/// Mutation: read `flags` from row 0 for every block.
#[test]
fn a_block_read_takes_the_null_flags_of_its_rows() {
    let tmp = TempDir::new().unwrap();
    let mut drain = drain_with_nulls(2_500);
    drain.schema.codecs[1] = ColumnCodec::FastLanesLz4;
    ColumnarSegmentWriter::new(tmp.path())
        .write_partition("blocks", &drain.view(), 0, 1, None)
        .unwrap();
    let (cells, ranges) = ColumnarSegmentReader::read_column_blocks(
        &tmp.path().join("blocks"),
        "n",
        ColumnType::Int64,
        None,
        &[1],
        None,
    )
    .unwrap();
    assert_eq!(ranges, vec![(0, DEFAULT_BLOCK_SIZE)]);
    for row in 0..cells.len() {
        let stored = row + DEFAULT_BLOCK_SIZE;
        let expected = (!stored.is_multiple_of(3)).then_some(stored as i64);
        assert_eq!(cells.as_i64().get(row), Some(expected), "row {stored}");
    }
}

/// Partition statistics cover present cells alone. A column of only NULL has
/// count 0 and matches no comparison. Rejects a minimum of 0, and a skipped
/// count of 2500.
///
/// Mutation: build the statistics from `cells.values()`.
#[test]
fn partition_statistics_leave_null_cells_out() {
    let tmp = TempDir::new().unwrap();
    ColumnarSegmentWriter::new(tmp.path())
        .write_partition("stats", &drain_with_nulls(2_500).view(), 0, 1, None)
        .unwrap();
    let part = tmp.path().join("stats");
    let stats = |name: &str| {
        ColumnarSegmentReader::metadata_column_stats(&part, name, None)
            .unwrap()
            .unwrap()
    };
    assert_eq!(stats("n").count, 1_666);
    assert_eq!(stats("n").min, Some(1.0));
    assert_eq!(stats("all_null").count, 0);
    let above = BlockPredicate::GreaterThan {
        column_idx: 4,
        threshold: -1.0,
    };
    assert!(!ColumnarSegmentReader::metadata_might_match(&part, "all_null", &above, None).unwrap());
    let index = ColumnarSegmentReader::read_sparse_index(&part, None).unwrap();
    assert!(index.filter_blocks(i64::MIN, i64::MAX, &[above]).is_empty());
    assert_eq!(index.filter_blocks(i64::MIN, i64::MAX, &[]).len(), 3);
}
