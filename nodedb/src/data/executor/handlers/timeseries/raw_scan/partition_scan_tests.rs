use std::path::{Path, PathBuf};

use super::*;
use crate::engine::timeseries::columnar_memtable::{
    ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
};
use crate::engine::timeseries::columnar_segment::test_partition::write_metric_partition as write_partition;
use crate::engine::timeseries::columnar_segment::{ColumnarSegmentWriter, column_file_name};

fn scan_of(limit: usize) -> PartitionScan<'static> {
    PartitionScan {
        time_range: (0, i64::MAX),
        limit,
        filter_predicates: &[],
        has_filters: false,
        rls_predicates: &[],
        kek: None,
        quarantine: None,
        io: None,
        deadline: None,
        budget: None,
        added: &[],
    }
}

/// The integer in field `timestamp` of `row`.
fn time_of(row: &rmpv::Value) -> i64 {
    let rmpv::Value::Map(fields) = row else {
        panic!("a row is a map");
    };
    fields
        .iter()
        .find(|(name, _)| name.as_str() == Some("timestamp"))
        .and_then(|(_, value)| value.as_i64())
        .expect("the time key is never NULL")
}

/// Every `.rs` file below `dir`.
fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read dir").flatten() {
        let path = entry.path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

/// A scoped thread joins before it returns, which stalls the core's whole
/// shard, and its spawn panics if the OS refuses. So a timeseries scan
/// path on a core must not use one. The check reads the sources.
#[test]
fn no_timeseries_scan_path_uses_scoped_threads() {
    let needle = concat!("thread", "::", "scope");
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src.join("data/executor/handlers/timeseries"), &mut files);
    rust_files(&src.join("engine/timeseries"), &mut files);
    assert!(!files.is_empty());

    let offenders: Vec<&PathBuf> = files
        .iter()
        .filter(|path| {
            std::fs::read_to_string(path)
                .expect("read source")
                .contains(needle)
        })
        .collect();

    assert!(offenders.is_empty(), "{offenders:?}");
}

/// An expired request stops at the first partition boundary, before any
/// file reads. The answer is an error and carries no rows.
#[test]
fn an_expired_deadline_stops_the_scan_at_a_partition_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dirs = vec![dir.path().join("ts-never-read")];
    let mut task = crate::data::executor::core_loop::tests::make_default_task();
    task.request.deadline = std::time::Instant::now() - std::time::Duration::from_millis(1);
    let check = DeadlineCheck::for_task(&task);
    let scan = PartitionScan {
        deadline: Some(ScanDeadline {
            check: &check,
            request_id: task.request_id(),
        }),
        ..scan_of(10)
    };

    let result = scan_partitions::<rmpv::Value>(&dirs, &scan, &CrsContext::builtin_only());

    assert!(matches!(result, Err(crate::Error::DeadlineExceeded { .. })));
}

/// A live deadline leaves the scan alone, through the core's batched reader.
#[test]
fn a_live_deadline_scans_through_the_batched_reader() {
    use crate::data::io::IoMetrics;
    use crate::data::io::uring_reader::UringReader;

    let dir = tempfile::tempdir().expect("tempdir");
    let dirs = vec![
        write_partition(dir.path(), "ts-a", &[100]),
        write_partition(dir.path(), "ts-b", &[200]),
    ];
    let task = crate::data::executor::core_loop::tests::make_default_task();
    let check = DeadlineCheck::for_task(&task);
    let reader = std::cell::RefCell::new(UringReader::new());
    let metrics = IoMetrics::default();
    let scan = PartitionScan {
        deadline: Some(ScanDeadline {
            check: &check,
            request_id: task.request_id(),
        }),
        io: Some(PartitionIo {
            reader: &reader,
            priority: crate::bridge::envelope::Priority::Normal,
            metrics: &metrics,
        }),
        ..scan_of(10)
    };

    let rows =
        scan_partitions::<rmpv::Value>(&dirs, &scan, &CrsContext::builtin_only()).expect("scan");

    assert_eq!(rows.len(), 2);
}

/// Partitions that overlap in time merge in timestamp order, the row limit
/// holds across them, and later partitions stay unread once it is met.
#[test]
fn partitions_merge_in_time_order_on_the_calling_thread() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dirs = vec![
        write_partition(dir.path(), "ts-a", &[100, 300]),
        write_partition(dir.path(), "ts-b", &[200, 400]),
    ];
    let crs = CrsContext::builtin_only();

    let rows = scan_partitions::<rmpv::Value>(&dirs, &scan_of(10), &crs).expect("scan");
    let times: Vec<i64> = rows.iter().map(time_of).collect();
    assert_eq!(times, vec![100, 200, 300, 400]);

    let unread = dir.path().join("ts-missing");
    let limited = vec![dirs[0].clone(), unread];
    let rows = scan_partitions::<rmpv::Value>(&limited, &scan_of(2), &crs)
        .expect("the limit ends the scan");
    assert_eq!(rows.len(), 2);
}

/// Partitions merge on the time key, not on the first integer of a row. The
/// integer column in front of the key is NULL in one partition and large in
/// the other. Rejects the order `[200, 100]`.
///
/// Mutation: sort `scan_partitions` by the first integer cell of each row.
#[test]
fn a_null_in_front_of_the_time_key_keeps_the_merge_order() {
    let dir = tempfile::tempdir().expect("tempdir");
    let write = |name: &str, n: ColumnValue, ts: i64| {
        let schema = ColumnarSchema {
            columns: vec![
                ("n".into(), ColumnType::Int64),
                ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ],
            timestamp_idx: 1,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
        };
        let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
        mt.ingest_row(1, &[n, ColumnValue::Timestamp(ts)])
            .expect("row");
        ColumnarSegmentWriter::new(dir.path())
            .write_partition(name, &mt.drain().view(), 0, 1, None)
            .expect("write");
        dir.path().join(name)
    };
    let dirs = vec![
        write("ts-a", ColumnValue::Null, 200),
        write("ts-b", ColumnValue::Int64(150), 100),
    ];
    let rows = scan_partitions::<rmpv::Value>(&dirs, &scan_of(10), &CrsContext::builtin_only())
        .expect("scan");
    assert_eq!(rows.iter().map(time_of).collect::<Vec<_>>(), vec![100, 200]);
}

/// A corrupt partition refuses the whole scan with a typed error.
#[test]
fn a_corrupt_partition_refuses_the_scan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let good = write_partition(dir.path(), "ts-a", &[100]);
    let full = write_partition(dir.path(), "ts-b", &[200, 201, 202]);
    let short = write_partition(dir.path(), "ts-c", &[300]);
    std::fs::copy(
        short.join(column_file_name("value")),
        full.join(column_file_name("value")),
    )
    .expect("swap column");
    let crs = CrsContext::builtin_only();

    let result = scan_partitions::<rmpv::Value>(&[good, full], &scan_of(10), &crs);

    assert!(matches!(result, Err(crate::Error::SegmentCorrupted { .. })));
}
