use super::*;
use crate::engine::timeseries::gorilla::GorillaEncoder;
use crate::engine::timeseries::reader::encode_tseg_header;
use crate::engine::timeseries::segment_index::SegmentIndex;
use nodedb_types::timeseries::SegmentRef;
use tempfile::TempDir;

/// Write one metric segment in the on-disk TSEG layout the reader expects:
/// header, kind byte, sample count, block length, Gorilla block.
fn write_metric_segment(l1_dir: &Path, filename: &str, block: &[u8], sample_count: u64) -> u64 {
    let mut buf = Vec::new();
    encode_tseg_header(&mut buf);
    buf.push(0x01); // kind = metric
    buf.extend_from_slice(&sample_count.to_le_bytes());
    buf.extend_from_slice(&(block.len() as u32).to_le_bytes());
    buf.extend_from_slice(block);

    std::fs::create_dir_all(l1_dir).unwrap();
    std::fs::write(l1_dir.join(filename), &buf).unwrap();
    buf.len() as u64
}

fn setup_test_data(dir: &TempDir) -> (SegmentIndex, DictionaryRegistry) {
    let l1_dir = dir.path().join("l1");

    // Two metric segments for series 1, covering adjacent time ranges.
    let mut enc1 = GorillaEncoder::new();
    for i in 0..50 {
        enc1.encode(1000 + i * 100, 10.0 + i as f64 * 0.5);
    }
    let mut enc2 = GorillaEncoder::new();
    for i in 0..50 {
        enc2.encode(6000 + i * 100, 50.0 + i as f64 * 0.3);
    }

    let mut idx = SegmentIndex::new();
    for (filename, block, min_ts, max_ts) in [
        ("ts-seg-1.seg", enc1.finish(), 1000i64, 5900i64),
        ("ts-seg-2.seg", enc2.finish(), 6000, 10900),
    ] {
        let size_bytes = write_metric_segment(&l1_dir, filename, &block, 50);
        idx.add(
            1,
            SegmentRef {
                path: filename.to_string(),
                min_ts,
                max_ts,
                kind: SegmentKind::Metric,
                size_bytes,
                created_at_ms: 0,
            },
        );
    }

    (idx, DictionaryRegistry::new())
}

#[test]
fn scan_metrics_full_range() {
    let dir = TempDir::new().unwrap();
    let (idx, registry) = setup_test_data(&dir);
    let l1_dir = dir.path().join("l1");

    let engine = TimeseriesQueryEngine::new(&idx, &l1_dir, &registry);

    let samples = engine.scan_metrics(1, &TimeRange::new(0, 20000)).unwrap();
    assert_eq!(samples.len(), 100); // 50 + 50
    // Verify sorted by timestamp.
    for w in samples.windows(2) {
        assert!(w[0].0 <= w[1].0);
    }
}

#[test]
fn scan_metrics_partial_range() {
    let dir = TempDir::new().unwrap();
    let (idx, registry) = setup_test_data(&dir);
    let l1_dir = dir.path().join("l1");

    let engine = TimeseriesQueryEngine::new(&idx, &l1_dir, &registry);

    // Only query the first segment's range.
    let samples = engine.scan_metrics(1, &TimeRange::new(2000, 4000)).unwrap();
    // Should get samples between ts 2000 and 4000 from the first segment.
    assert!(!samples.is_empty());
    for &(ts, _) in &samples {
        assert!((2000..=4000).contains(&ts));
    }
}

#[test]
fn aggregate_metrics_works() {
    let dir = TempDir::new().unwrap();
    let (idx, registry) = setup_test_data(&dir);
    let l1_dir = dir.path().join("l1");

    let engine = TimeseriesQueryEngine::new(&idx, &l1_dir, &registry);

    let agg = engine
        .aggregate_metrics(1, &TimeRange::new(0, 20000))
        .unwrap()
        .unwrap();
    assert_eq!(agg.count, 100);
    assert!(agg.min < agg.max);
}

#[test]
fn downsample_reduces_points() {
    let dir = TempDir::new().unwrap();
    let (idx, registry) = setup_test_data(&dir);
    let l1_dir = dir.path().join("l1");

    let engine = TimeseriesQueryEngine::new(&idx, &l1_dir, &registry);

    let full = engine.scan_metrics(1, &TimeRange::new(0, 20000)).unwrap();
    let downsampled = engine
        .downsample_metrics(1, &TimeRange::new(0, 20000), 5000)
        .unwrap();

    assert!(downsampled.len() < full.len());
    assert!(!downsampled.is_empty());
}

#[test]
fn empty_series_returns_empty() {
    let dir = TempDir::new().unwrap();
    let idx = SegmentIndex::new();
    let registry = DictionaryRegistry::new();
    let l1_dir = dir.path().join("l1");

    let engine = TimeseriesQueryEngine::new(&idx, &l1_dir, &registry);

    let samples = engine
        .scan_metrics(999, &TimeRange::new(0, 100000))
        .unwrap();
    assert!(samples.is_empty());
}
