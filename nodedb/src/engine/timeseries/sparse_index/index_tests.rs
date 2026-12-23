use super::super::super::columnar_memtable::{
    Cells, ColumnData, ColumnType, ColumnarSchema, TimeKind,
};
use super::*;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

fn make_test_columns(row_count: usize) -> (Vec<ColumnData>, ColumnarSchema) {
    let timestamps: Vec<i64> = (0..row_count as i64)
        .map(|i| 1_700_000_000_000 + i * 10_000)
        .collect();
    let values: Vec<f64> = (0..row_count).map(|i| (i % 100) as f64).collect();

    let columns = vec![
        ColumnData::Timestamp(timestamps.into()),
        ColumnData::Float64(values.into()),
    ];
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("cpu".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    (columns, schema)
}

#[test]
fn from_bytes_rejects_huge_column_count_with_tiny_input() {
    let mut data = vec![0u8; 16];
    data[..4].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    data[12..16].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        SparseIndex::from_bytes(&data),
        Err(SparseIndexError::Truncated) | Err(SparseIndexError::Corrupt(_))
    ));
}

#[test]
fn from_bytes_rejects_huge_block_count_with_tiny_input() {
    let mut data = vec![0u8; 16];
    data[..4].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    data[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
    assert!(matches!(
        SparseIndex::from_bytes(&data),
        Err(SparseIndexError::Truncated) | Err(SparseIndexError::Corrupt(_))
    ));
}

#[test]
fn build_empty() {
    let columns = vec![
        ColumnData::Timestamp(vec![].into()),
        ColumnData::Float64(vec![].into()),
    ];
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("cpu".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    let idx = SparseIndex::build(&columns, &schema, 0, 1024);
    assert_eq!(idx.block_count(), 0);
    assert_eq!(idx.total_rows(), 0);
}

#[test]
fn build_single_block() {
    let (columns, schema) = make_test_columns(500);
    let idx = SparseIndex::build(&columns, &schema, 500, 1024);
    assert_eq!(idx.block_count(), 1);
    assert_eq!(idx.total_rows(), 500);
    assert_eq!(idx.blocks[0].row_offset, 0);
    assert_eq!(idx.blocks[0].row_count, 500);
    assert_eq!(idx.blocks[0].min_ts, 1_700_000_000_000);
    assert_eq!(idx.blocks[0].max_ts, 1_700_000_000_000 + 499 * 10_000);
}

#[test]
fn build_multiple_blocks() {
    let (columns, schema) = make_test_columns(3000);
    let idx = SparseIndex::build(&columns, &schema, 3000, 1024);
    assert_eq!(idx.block_count(), 3);
    assert_eq!(idx.total_rows(), 3000);

    assert_eq!(idx.blocks[0].row_count, 1024);
    assert_eq!(idx.blocks[1].row_count, 1024);
    assert_eq!(idx.blocks[2].row_count, 952);
}

#[test]
fn block_level_stats() {
    let (columns, schema) = make_test_columns(2048);
    let idx = SparseIndex::build(&columns, &schema, 2048, 1024);
    assert_eq!(idx.block_count(), 2);

    let cpu_stats_0 = &idx.blocks[0].column_stats[1];
    assert_eq!(cpu_stats_0.min, 0.0);
    assert_eq!(cpu_stats_0.max, 99.0);

    let cpu_stats_1 = &idx.blocks[1].column_stats[1];
    assert_eq!(cpu_stats_1.min, 0.0);
    assert_eq!(cpu_stats_1.max, 99.0);
}

#[test]
fn time_range_query() {
    let (columns, schema) = make_test_columns(10_000);
    let idx = SparseIndex::build(&columns, &schema, 10_000, 1024);
    assert_eq!(idx.block_count(), 10);

    let ts_start = 1_700_000_000_000 + 5000 * 10_000;
    let ts_end = 1_700_000_000_000 + 6000 * 10_000;
    let matching = idx.blocks_in_time_range(ts_start, ts_end);

    assert!(!matching.is_empty());
    assert!(matching.len() <= 3);
    assert!(!matching.contains(&0));
}

#[test]
fn time_range_no_overlap() {
    let (columns, schema) = make_test_columns(1000);
    let idx = SparseIndex::build(&columns, &schema, 1000, 1024);

    let matching = idx.blocks_in_time_range(i64::MAX - 1, i64::MAX);
    assert!(matching.is_empty());

    let matching = idx.blocks_in_time_range(0, 1);
    assert!(matching.is_empty());
}

#[test]
fn predicate_pushdown() {
    let timestamps: Vec<i64> = (0..2048).map(|i| 1_700_000_000_000 + i * 10_000).collect();
    let values: Vec<f64> = (0..2048)
        .map(|i| {
            if i < 1024 {
                (i % 50) as f64
            } else {
                50.0 + (i % 50) as f64
            }
        })
        .collect();
    let columns = vec![
        ColumnData::Timestamp(timestamps.into()),
        ColumnData::Float64(values.into()),
    ];
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("cpu".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
    };
    let idx = SparseIndex::build(&columns, &schema, 2048, 1024);
    assert_eq!(idx.block_count(), 2);

    assert_eq!(idx.blocks[0].column_stats[1].max, 49.0);
    assert_eq!(idx.blocks[1].column_stats[1].min, 50.0);

    let preds = vec![BlockPredicate::GreaterThan {
        column_idx: 1,
        threshold: 60.0,
    }];
    let matching = idx.filter_blocks(i64::MIN, i64::MAX, &preds);
    assert_eq!(matching, vec![1]);

    let preds = vec![BlockPredicate::LessThan {
        column_idx: 1,
        threshold: 10.0,
    }];
    let matching = idx.filter_blocks(i64::MIN, i64::MAX, &preds);
    assert_eq!(matching, vec![0]);

    let preds = vec![BlockPredicate::Between {
        column_idx: 1,
        low: 45.0,
        high: 55.0,
    }];
    let matching = idx.filter_blocks(i64::MIN, i64::MAX, &preds);
    assert_eq!(matching, vec![0, 1]);
}

#[test]
fn combined_time_and_predicate() {
    let (columns, schema) = make_test_columns(10_000);
    let idx = SparseIndex::build(&columns, &schema, 10_000, 1024);

    let ts_start = 1_700_000_000_000 + 8000 * 10_000;
    let ts_end = 1_700_000_000_000 + 9999 * 10_000;
    let preds = vec![BlockPredicate::GreaterThan {
        column_idx: 1,
        threshold: 50.0,
    }];
    let matching = idx.filter_blocks(ts_start, ts_end, &preds);

    assert!(!matching.is_empty());
    assert!(matching.len() <= 3);
    for &bi in &matching {
        assert!(bi >= 7, "block {bi} should not be in range");
    }
}

#[test]
fn serialization_roundtrip() {
    let (columns, schema) = make_test_columns(5000);
    let idx = SparseIndex::build(&columns, &schema, 5000, 1024);
    let bytes = idx.to_bytes();
    let recovered = SparseIndex::from_bytes(&bytes).unwrap();

    assert_eq!(recovered.block_size, idx.block_size);
    assert_eq!(recovered.column_names, idx.column_names);
    assert_eq!(recovered.blocks.len(), idx.blocks.len());

    for (a, b) in idx.blocks.iter().zip(recovered.blocks.iter()) {
        assert_eq!(a.row_offset, b.row_offset);
        assert_eq!(a.row_count, b.row_count);
        assert_eq!(a.min_ts, b.min_ts);
        assert_eq!(a.max_ts, b.max_ts);
        for (sa, sb) in a.column_stats.iter().zip(b.column_stats.iter()) {
            assert_eq!(sa.min.to_bits(), sb.min.to_bits());
            assert_eq!(sa.max.to_bits(), sb.max.to_bits());
        }
    }
}

#[test]
fn serialization_empty() {
    let idx = SparseIndex {
        block_size: 1024,
        column_names: vec!["ts".into(), "val".into()],
        blocks: vec![],
    };
    let bytes = idx.to_bytes();
    let recovered = SparseIndex::from_bytes(&bytes).unwrap();
    assert_eq!(recovered.block_count(), 0);
    assert_eq!(recovered.column_names.len(), 2);
}

#[test]
fn large_partition_skip_rate() {
    let row_count = 86_400_000usize;
    let block_size = 1024;
    let block_count = row_count.div_ceil(block_size);

    let blocks: Vec<BlockEntry> = (0..block_count)
        .map(|i| {
            let row_start = i * block_size;
            let row_end = (row_start + block_size).min(row_count);
            let count = row_end - row_start;
            let min_ts = 1_700_000_000_000 + (row_start as i64);
            let max_ts = min_ts + count as i64 - 1;
            BlockEntry {
                row_offset: row_start as u32,
                row_count: count as u32,
                min_ts,
                max_ts,
                column_stats: vec![],
            }
        })
        .collect();

    let idx = SparseIndex {
        block_size: block_size as u32,
        column_names: vec!["ts".into()],
        blocks,
    };

    let query_start = 1_700_000_000_000 + 40_000_000;
    let query_end = query_start + 3_600_000;
    let matching = idx.blocks_in_time_range(query_start, query_end);

    let skip_rate = 1.0 - (matching.len() as f64 / idx.block_count() as f64);
    assert!(
        skip_rate > 0.95,
        "expected >95% skip rate, got {:.1}% (matched {} of {} blocks)",
        skip_rate * 100.0,
        matching.len(),
        idx.block_count()
    );
}

#[test]
fn column_index_lookup() {
    let (columns, schema) = make_test_columns(100);
    let idx = SparseIndex::build(&columns, &schema, 100, 1024);
    assert_eq!(idx.column_index("timestamp"), Some(0));
    assert_eq!(idx.column_index("cpu"), Some(1));
    assert_eq!(idx.column_index("nonexistent"), None);
}

/// A block with a stored NaN keeps no bound, so no comparison skips it, and a
/// NULL cell never widens a bound. Rejects a minimum of 0 from a NULL cell.
///
/// Mutation: fold `cells.values()` in `i64_bounds`.
#[test]
fn block_bounds_leave_null_cells_out_and_a_nan_drops_them() {
    let mut ints = Cells::from(vec![7, 9]);
    ints.push(None);
    let columns = vec![
        ColumnData::Timestamp(vec![1, 2, 3].into()),
        ColumnData::Int64(ints),
        ColumnData::Float64(vec![1.0, f64::NAN, 2.0].into()),
    ];
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), MILLIS),
            ("n".into(), ColumnType::Int64),
            ("f".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let idx = SparseIndex::build(&columns, &schema, 3, 1024);
    let stats = &idx.blocks[0].column_stats;
    assert_eq!((stats[1].min, stats[1].max), (7.0, 9.0));
    let above = BlockPredicate::GreaterThan {
        column_idx: 2,
        threshold: 100.0,
    };
    assert_eq!(idx.filter_blocks(i64::MIN, i64::MAX, &[above]).len(), 1);
}
