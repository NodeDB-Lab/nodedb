use nodedb_types::timeseries::IngestResult;

use super::super::columnar_memtable::{ColumnValue, ColumnarMemtable, ColumnarMemtableConfig};
use super::*;

/// Ingest one `(timestamp, value)` row into a metric-layout memtable.
fn ingest_sample(mt: &mut ColumnarMemtable, series_id: u64, ts: i64, value: f64) -> IngestResult {
    mt.ingest_row(
        series_id,
        &[ColumnValue::Timestamp(ts), ColumnValue::Float64(value)],
    )
    .expect("a metric row fits the metric layout")
}

/// `ScopedMemory` bound to the timeseries engine, backed by a real
/// governor with ample per-engine limits.
fn test_memory() -> ScopedMemory {
    ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        nodedb_mem::EngineId::Timeseries,
    )
}

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: nodedb_types::config::tuning::TimeseriesToning::default()
            .memtable_budget_bytes,
        hard_memory_limit: 80 * 1024 * 1024,
        max_tag_cardinality: 100_000,
    }
}

#[test]
fn schema_conversion() {
    let ts_schema = super::super::columnar_memtable::ColumnarSchema {
        columns: vec![
            (
                "timestamp".into(),
                TsColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive)),
            ),
            ("value".into(), TsColumnType::Float64),
            ("host".into(), TsColumnType::Symbol),
            (
                "seen_at".into(),
                TsColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc)),
            ),
            (
                "_ts_system".into(),
                TsColumnType::Timestamp(TimeKind::Millis),
            ),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 5],
    };

    let shared = ts_schema_to_shared(&ts_schema);
    assert_eq!(shared.columns.len(), 5);
    assert_eq!(shared.columns[0].column_type, SharedColumnType::Timestamp);
    assert_eq!(shared.columns[1].column_type, SharedColumnType::Float64);
    // Symbol → Int64 in shared format.
    assert_eq!(shared.columns[2].column_type, SharedColumnType::Int64);
    assert_eq!(shared.columns[3].column_type, SharedColumnType::Timestamptz);
    // A millisecond integer time column is the integer it was declared as.
    assert_eq!(shared.columns[4].column_type, SharedColumnType::Int64);
}

#[test]
fn drain_to_shared_segment_roundtrip() {
    let mut mt = ColumnarMemtable::new_metric(default_config());

    for i in 0..100 {
        let result = ingest_sample(&mut mt, i % 10, 1000 + i as i64, i as f64 * 0.5);
        assert_ne!(result, IngestResult::Rejected);
    }

    let drain = mt.drain();
    assert_eq!(drain.row_count, 100);

    // Write as shared segment.
    let segment = write_ts_drain_as_segment(&drain, None, test_memory()).expect("write segment");

    // Read back and verify.
    let reader = nodedb_columnar::reader::SegmentReader::open(&segment).expect("open");
    assert_eq!(reader.row_count(), 100);
    assert_eq!(reader.column_count(), 2); // timestamp + value

    // Verify timestamp column.
    let ts_col = reader.read_column(0).expect("read ts");
    match ts_col {
        nodedb_columnar::reader::DecodedColumn::Int64 { values, valid } => {
            assert_eq!(values.len(), 100);
            assert_eq!(values[0], 1000);
            assert_eq!(values[99], 1099);
            assert!(valid.iter().all(|&v| v));
        }
        _ => panic!("expected Int64 for timestamps"),
    }

    // Verify footer has timeseries profile tag.
    let footer = reader.footer();
    assert_eq!(
        footer.profile_tag,
        nodedb_columnar::writer::PROFILE_TIMESERIES
    );
}

#[test]
fn timestamp_block_stats_extraction() {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    for i in 0..50 {
        ingest_sample(&mut mt, 1, 2000 + i as i64, 1.0);
    }

    let drain = mt.drain();
    let segment = write_ts_drain_as_segment(&drain, None, test_memory()).expect("write");
    let stats = extract_timestamp_block_stats(&segment).expect("stats");

    assert_eq!(stats.len(), 1); // 50 rows < 1024 block size = 1 block.
    assert_eq!(stats[0].min, 2000.0);
    assert_eq!(stats[0].max, 2049.0);
    assert_eq!(stats[0].row_count, 50);
}

// -- Read path tests --

fn write_test_segment(count: usize, start_ts: i64) -> Vec<u8> {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    for i in 0..count {
        ingest_sample(
            &mut mt,
            (i % 5) as u64,
            start_ts + i as i64,
            i as f64 * 0.25,
        );
    }
    let drain = mt.drain();
    write_ts_drain_as_segment(&drain, None, test_memory()).expect("write")
}

#[test]
fn scan_full_range() {
    let segment = write_test_segment(100, 1000);

    let result = scan_shared_segment(&segment, 0, 1, 1000, 1099).expect("scan");

    assert_eq!(result.timestamps.len(), 100);
    assert_eq!(result.values.len(), 100);
    assert!(result.ts_valid.iter().all(|&v| v));
    assert_eq!(result.timestamps[0], 1000);
    assert_eq!(result.timestamps[99], 1099);
    assert!((result.values[0] - 0.0).abs() < 0.001);
    assert!((result.values[4] - 1.0).abs() < 0.001);
}

#[test]
fn scan_filtered_range() {
    let segment = write_test_segment(100, 1000);

    // Only rows with ts in [1050, 1060].
    let (ts, vals) = scan_shared_segment_filtered(&segment, 0, 1, 1050, 1060).expect("scan");

    assert_eq!(ts.len(), 11); // 1050..=1060 = 11 rows.
    assert_eq!(ts[0], 1050);
    assert_eq!(ts[10], 1060);
    assert_eq!(vals.len(), 11);
}

#[test]
fn scan_empty_range() {
    let segment = write_test_segment(100, 1000);

    // Range outside segment data.
    let (ts, vals) = scan_shared_segment_filtered(&segment, 0, 1, 5000, 6000).expect("scan");

    assert!(ts.is_empty());
    assert!(vals.is_empty());
}

#[test]
fn scan_block_level_skip() {
    // Create a large segment with multiple blocks (>1024 rows).
    let segment = write_test_segment(3000, 0);

    // Query only the last block: ts in [2500, 2999].
    let result = scan_shared_segment(&segment, 0, 1, 2500, 2999).expect("scan");

    // Block 0 [0..1023] and block 1 [1024..2047] should be skipped.
    // Block 2 [2048..2999] should be read.
    // Skipped blocks produce null-filled rows (valid=false).
    let valid_count = result.ts_valid.iter().filter(|&&v| v).count();
    // Block 2 has 952 rows (3000-2048), all valid.
    assert_eq!(valid_count, 952);

    // Use filtered scan to get only the matching rows.
    let (ts, _) = scan_shared_segment_filtered(&segment, 0, 1, 2500, 2999).expect("filtered");
    assert_eq!(ts.len(), 500); // 2500..=2999 = 500 rows.
}

#[test]
fn read_arbitrary_column() {
    let segment = write_test_segment(50, 1000);

    let col = read_column_from_shared(&segment, 1).expect("read value col");
    match col {
        DecodedColumn::Float64 { values, valid } => {
            assert_eq!(values.len(), 50);
            assert!(valid.iter().all(|&v| v));
            assert!((values[0] - 0.0).abs() < 0.001);
            assert!((values[4] - 1.0).abs() < 0.001);
        }
        _ => panic!("expected Float64 for value column"),
    }
}

// -- lossless i64 predicate pushdown for large timestamps -----------

/// Write a segment whose timestamp column uses values far above 2^53.
///
/// These values are not exactly representable in f64, so the old
/// `ScanPredicate::gte(ts_col_idx, start_ms as f64)` path would round
/// the predicate and produce incorrect block-skip decisions.
fn write_large_ts_segment(start_ts: i64, count: usize) -> Vec<u8> {
    let mut mt = ColumnarMemtable::new_metric(default_config());
    for i in 0..count {
        let ts = start_ts + i as i64;
        let result = ingest_sample(&mut mt, (i % 3) as u64, ts, i as f64);
        assert_ne!(result, IngestResult::Rejected);
    }
    let drain = mt.drain();
    write_ts_drain_as_segment(&drain, None, test_memory()).expect("write large-ts segment")
}

/// end-to-end block skip with timestamps outside ±2^53.
///
/// The segment contains 50 rows with timestamps in
/// [LARGE_BASE, LARGE_BASE + 49]. We query with a range that is entirely
/// above the segment's max timestamp. The block must be skipped (no valid
/// rows returned).
///
/// Without the fix (`start_ms as f64` cast), the predicate value would
/// round to the same f64 as the block's min/max and the skip decision
/// could be wrong.
#[test]
fn large_ts_block_skipped_when_range_above_segment() {
    // 2^53 + 1_000_000 — well outside the exact f64 representable range.
    const LARGE_BASE: i64 = 9_007_199_255_740_993_i64; // 2^53 + 1_000_000

    let segment = write_large_ts_segment(LARGE_BASE, 50);

    // Query a range entirely above the segment: [LARGE_BASE + 100, LARGE_BASE + 200].
    // The block contains [LARGE_BASE, LARGE_BASE + 49], so it should be skipped.
    let query_start = LARGE_BASE + 100;
    let query_end = LARGE_BASE + 200;
    let (ts, vals) =
        scan_shared_segment_filtered(&segment, 0, 1, query_start, query_end).expect("scan");

    assert!(
        ts.is_empty(),
        "expected no rows: block [{LARGE_BASE}, {}] is below query [{query_start}, {query_end}]",
        LARGE_BASE + 49
    );
    assert!(vals.is_empty());
}

/// end-to-end block NOT skipped when range overlaps large timestamps.
///
/// The segment contains rows with timestamps in [LARGE_BASE, LARGE_BASE + 49].
/// We query for [LARGE_BASE + 10, LARGE_BASE + 20]. The block must NOT be
/// skipped, and the filtered scan must return exactly 11 rows.
#[test]
fn large_ts_block_not_skipped_when_range_overlaps_segment() {
    const LARGE_BASE: i64 = 9_007_199_255_740_993_i64;

    let segment = write_large_ts_segment(LARGE_BASE, 50);

    let query_start = LARGE_BASE + 10;
    let query_end = LARGE_BASE + 20;
    let (ts, _) =
        scan_shared_segment_filtered(&segment, 0, 1, query_start, query_end).expect("scan");

    assert_eq!(
        ts.len(),
        11,
        "expected 11 rows for ts in [{query_start}, {query_end}]"
    );
    assert_eq!(ts[0], query_start);
    assert_eq!(ts[10], query_end);
}
