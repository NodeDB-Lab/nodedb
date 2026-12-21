use super::*;
use crate::engine::timeseries::gorilla::GorillaEncoder;
use tempfile::TempDir;

/// Build a valid TSEG header buffer.
fn make_tseg_header() -> Vec<u8> {
    let mut buf = Vec::new();
    encode_tseg_header(&mut buf);
    buf
}

fn write_test_metric_segment(dir: &Path, samples: &[(i64, f64)]) -> std::path::PathBuf {
    let mut encoder = GorillaEncoder::new();
    for &(ts, val) in samples {
        encoder.encode(ts, val);
    }
    let gorilla_block = encoder.finish();

    let path = dir.join("test-metric.seg");
    let mut buf = make_tseg_header();
    buf.push(KIND_METRIC);
    buf.extend_from_slice(&(samples.len() as u64).to_le_bytes());
    buf.extend_from_slice(&(gorilla_block.len() as u32).to_le_bytes());
    buf.extend_from_slice(&gorilla_block);
    std::fs::write(&path, &buf).unwrap();
    path
}

#[test]
fn read_metric_segment_roundtrip() {
    let dir = TempDir::new().unwrap();
    let samples = vec![(1000i64, 42.0f64), (2000, 43.5), (3000, 41.0), (4000, 44.2)];
    let path = write_test_metric_segment(dir.path(), &samples);

    let data = read_metric_segment(&path).unwrap();
    assert_eq!(data.samples.len(), 4);
    assert_eq!(data.samples[0].0, 1000);
    assert!((data.samples[0].1 - 42.0).abs() < f64::EPSILON);
    assert_eq!(data.samples[3].0, 4000);
}

#[test]
fn aggregation_basic() {
    let samples = vec![(1000i64, 10.0f64), (2000, 20.0), (3000, 30.0), (4000, 40.0)];
    let agg = MetricAggregation::compute(&samples).unwrap();
    assert_eq!(agg.count, 4);
    assert!((agg.sum - 100.0).abs() < f64::EPSILON);
    assert!((agg.avg() - 25.0).abs() < f64::EPSILON);
    assert!((agg.min - 10.0).abs() < f64::EPSILON);
    assert!((agg.max - 40.0).abs() < f64::EPSILON);
}

#[test]
fn aggregation_empty() {
    assert!(MetricAggregation::compute(&[]).is_none());
}

#[test]
fn aggregation_merge() {
    let a = MetricAggregation {
        count: 2,
        sum: 30.0,
        min: 10.0,
        max: 20.0,
        first_ts: 1000,
        last_ts: 2000,
    };
    let b = MetricAggregation {
        count: 2,
        sum: 70.0,
        min: 30.0,
        max: 40.0,
        first_ts: 3000,
        last_ts: 4000,
    };
    let merged = a.merge(&b);
    assert_eq!(merged.count, 4);
    assert!((merged.sum - 100.0).abs() < f64::EPSILON);
    assert!((merged.min - 10.0).abs() < f64::EPSILON);
    assert!((merged.max - 40.0).abs() < f64::EPSILON);
    assert_eq!(merged.first_ts, 1000);
    assert_eq!(merged.last_ts, 4000);
}

#[test]
fn downsample_basic() {
    let samples: Vec<(i64, f64)> = (0..100).map(|i| (i * 100, i as f64)).collect();
    let downsampled = downsample(&samples, 1000);
    assert_eq!(downsampled.len(), 10);
    assert_eq!(downsampled[0].0, 0);
    assert!((downsampled[0].1 - 4.5).abs() < f64::EPSILON);
    assert_eq!(downsampled[9].0, 9000);
    assert!((downsampled[9].1 - 94.5).abs() < f64::EPSILON);
}

#[test]
fn downsample_empty() {
    assert!(downsample(&[], 1000).is_empty());
}

#[test]
fn invalid_segment_errors() {
    let dir = TempDir::new().unwrap();

    // Too small.
    let path = dir.path().join("tiny.seg");
    std::fs::write(&path, [0u8; 3]).unwrap();
    assert!(matches!(
        read_metric_segment(&path),
        Err(SegmentReadError::TooSmall { .. })
    ));

    // Bad magic.
    let path = dir.path().join("bad_magic.seg");
    let mut buf = vec![0u8; TSEG_HEADER_SIZE + 13];
    buf[0] = b'X'; // corrupt magic
    std::fs::write(&path, &buf).unwrap();
    assert!(matches!(
        read_metric_segment(&path),
        Err(SegmentReadError::InvalidMagic)
    ));
}

// ── TSEG golden tests ───────────────────────────────────────────────

/// Verify the exact byte layout of the TSEG header.
#[test]
fn tseg_golden_header_bytes() {
    let mut buf = Vec::new();
    encode_tseg_header(&mut buf);
    assert_eq!(buf.len(), TSEG_HEADER_SIZE);

    // Bytes 0..4: magic
    assert_eq!(&buf[0..4], b"TSEG");

    // Bytes 4..6: version = 1 LE
    assert_eq!(u16::from_le_bytes([buf[4], buf[5]]), TSEG_HEADER_VERSION);

    // Bytes 6..8: reserved = 0
    assert_eq!(&buf[6..8], &[0, 0]);

    // Bytes 8..12: CRC32C over bytes 0..8
    let expected_crc = crc32c::crc32c(&buf[0..8]);
    let stored_crc = u32::from_le_bytes([buf[8], buf[9], buf[10], buf[11]]);
    assert_eq!(stored_crc, expected_crc);
}

/// Version != 1 must be rejected.
#[test]
fn tseg_rejects_unsupported_version() {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"TSEG");
    buf.extend_from_slice(&2u16.to_le_bytes()); // version = 2
    buf.extend_from_slice(&0u16.to_le_bytes()); // reserved
    let crc = crc32c::crc32c(&buf[..8]);
    buf.extend_from_slice(&crc.to_le_bytes());

    let err = decode_tseg_header(&buf).unwrap_err();
    assert!(
        matches!(err, SegmentReadError::UnsupportedVersion { version: 2 }),
        "expected UnsupportedVersion {{version: 2}}, got {err:?}"
    );
}

/// Corrupt CRC must be rejected.
#[test]
fn tseg_rejects_bad_crc() {
    let mut buf = make_tseg_header();
    buf[8] ^= 0xFF; // flip first CRC byte
    let err = decode_tseg_header(&buf).unwrap_err();
    assert!(
        matches!(err, SegmentReadError::InvalidHeaderCrc { .. }),
        "expected InvalidHeaderCrc, got {err:?}"
    );
}
