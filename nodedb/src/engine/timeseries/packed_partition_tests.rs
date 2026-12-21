use super::*;
use nodedb_types::timeseries::PartitionState;
use tempfile::TempDir;

fn test_meta() -> PartitionMeta {
    PartitionMeta {
        min_ts: 1000,
        max_ts: 2000,
        row_count: 100,
        size_bytes: 0,
        schema_version: 1,
        state: PartitionState::Sealed,
        interval_ms: 86_400_000,
        last_flushed_wal_lsn: 0,
        column_stats: HashMap::new(),
        max_system_ts: 0,
        ended_at: None,
    }
}

fn test_kek() -> WalEncryptionKey {
    WalEncryptionKey::from_bytes(&[0x37u8; 32]).unwrap()
}

#[test]
fn write_and_read_footer() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("test.ndpk");

    let columns = vec![
        ("timestamp".to_string(), vec![1u8, 2, 3, 4, 5]),
        ("value".to_string(), vec![10, 20, 30]),
    ];
    let schema = vec![
        PackedColumnSchema {
            name: "timestamp".into(),
            col_type: "timestamp".into(),
            codec: ColumnCodec::DeltaFastLanesLz4,
        },
        PackedColumnSchema {
            name: "value".into(),
            col_type: "float64".into(),
            codec: ColumnCodec::AlpFastLanesLz4,
        },
    ];

    let size = write_packed(&path, &columns, None, &schema, &test_meta(), None).unwrap();
    assert!(size > 0);

    let footer = read_footer(&path).unwrap();
    assert_eq!(footer.column_ranges.len(), 2);
    assert_eq!(footer.column_ranges["timestamp"], (0, 5));
    assert_eq!(footer.column_ranges["value"], (5, 3));
    assert_eq!(footer.meta.row_count, 100);
    assert!(!footer.payload_encrypted);
}

#[test]
fn read_single_column() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("test.ndpk");

    let ts_data = vec![1u8, 2, 3, 4, 5];
    let val_data = vec![10u8, 20, 30];
    let columns = vec![
        ("timestamp".to_string(), ts_data.clone()),
        ("value".to_string(), val_data.clone()),
    ];

    write_packed(&path, &columns, None, &[], &test_meta(), None).unwrap();

    let footer = read_footer(&path).unwrap();
    let ts_bytes = read_column(&path, &footer, "timestamp", None).unwrap();
    assert_eq!(ts_bytes, ts_data);

    let val_bytes = read_column(&path, &footer, "value", None).unwrap();
    assert_eq!(val_bytes, val_data);
}

#[test]
fn http_range_headers_for_projection() {
    let mut column_ranges = HashMap::new();
    column_ranges.insert("timestamp".to_string(), (0u64, 1000));
    column_ranges.insert("cpu".to_string(), (1000, 500));
    column_ranges.insert("host".to_string(), (1500, 200));

    let footer = PackedFooter {
        column_ranges,
        sparse_index_range: None,
        schema: vec![],
        meta: test_meta(),
        payload_encrypted: false,
    };

    let ranges = http_range_headers(&footer, &["cpu"]);
    assert_eq!(ranges.len(), 1);
    assert_eq!(ranges[0].0, "cpu");
    assert_eq!(ranges[0].1, "bytes=1000-1499");
}

#[test]
fn with_sparse_index() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("test.ndpk");

    let sparse_data = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let columns = vec![("ts".to_string(), vec![1, 2, 3])];

    write_packed(&path, &columns, Some(&sparse_data), &[], &test_meta(), None).unwrap();

    let footer = read_footer(&path).unwrap();
    assert!(footer.sparse_index_range.is_some());
    let (offset, length) = footer.sparse_index_range.unwrap();
    assert_eq!(offset, 3); // After the 3-byte ts column.
    assert_eq!(length, 4);
}

#[test]
fn invalid_magic() {
    let data = vec![0u8; 100]; // No magic at EOF.
    assert!(read_footer_from_bytes(&data).is_err());
}

#[test]
fn projection_pushdown_skips_columns() {
    let mut ranges = HashMap::new();
    ranges.insert("ts".to_string(), (0u64, 10000));
    ranges.insert("cpu".to_string(), (10000, 5000));
    ranges.insert("mem".to_string(), (15000, 5000));
    ranges.insert("host".to_string(), (20000, 2000));

    let footer = PackedFooter {
        column_ranges: ranges,
        sparse_index_range: None,
        schema: vec![],
        meta: test_meta(),
        payload_encrypted: false,
    };

    let headers = http_range_headers(&footer, &["ts", "cpu"]);
    assert_eq!(headers.len(), 2);

    let fetched: u64 = headers
        .iter()
        .map(|(name, _)| footer.column_ranges[name].1)
        .sum();
    assert_eq!(fetched, 15000);
}

// ── packed-partition golden tests ────────────────────────────────────

/// Verify tail layout byte by byte.
#[test]
fn packed_golden_tail_bytes() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("golden.ndpk");
    let columns = vec![("ts".to_string(), vec![1u8, 2, 3])];
    write_packed(&path, &columns, None, &[], &test_meta(), None).unwrap();

    let data = std::fs::read(&path).unwrap();
    let n = data.len();

    // Last 4 bytes: magic
    assert_eq!(&data[n - 4..], b"NDPK");

    // Bytes -6..-4: version = 1 LE
    let version = u16::from_le_bytes([data[n - 6], data[n - 5]]);
    assert_eq!(version, PACKED_VERSION);

    // Bytes -10..-6: crc32c
    let crc_stored = u32::from_le_bytes([data[n - 10], data[n - 9], data[n - 8], data[n - 7]]);

    // Bytes -14..-10: footer_len
    let footer_len =
        u32::from_le_bytes([data[n - 14], data[n - 13], data[n - 12], data[n - 11]]) as usize;

    // Footer body is immediately before the tail.
    let body_end = n - PACKED_TAIL_SIZE;
    let body_start = body_end - footer_len;
    let footer_body = &data[body_start..body_end];

    // CRC must be internally consistent.
    let crc_calc = crc32c::crc32c(footer_body);
    assert_eq!(
        crc_stored, crc_calc,
        "golden: stored CRC does not match re-computed CRC over body"
    );

    // Body must deserialize correctly.
    let footer: PackedFooter = zerompk::from_msgpack(footer_body).unwrap();
    assert_eq!(footer.column_ranges["ts"], (0, 3));
}

/// Version != 1 must be rejected.
#[test]
fn packed_rejects_unsupported_version() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("v2.ndpk");
    let columns = vec![("ts".to_string(), vec![1u8])];
    write_packed(&path, &columns, None, &[], &test_meta(), None).unwrap();

    let mut data = std::fs::read(&path).unwrap();
    let n = data.len();
    // Patch version bytes (-6..-4) to version = 2.
    let v2 = 2u16.to_le_bytes();
    data[n - 6] = v2[0];
    data[n - 5] = v2[1];

    let err = read_footer_from_bytes(&data).unwrap_err();
    assert!(
        matches!(err, PackedError::UnsupportedVersion { version: 2 }),
        "expected UnsupportedVersion {{version: 2}}, got {err:?}"
    );
}

/// Corrupt CRC must be rejected.
#[test]
fn packed_rejects_bad_crc() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("bad_crc.ndpk");
    let columns = vec![("ts".to_string(), vec![1u8])];
    write_packed(&path, &columns, None, &[], &test_meta(), None).unwrap();

    let mut data = std::fs::read(&path).unwrap();
    let n = data.len();
    // Flip a byte in the CRC field at -10..-6.
    data[n - 10] ^= 0xFF;

    let err = read_footer_from_bytes(&data).unwrap_err();
    assert!(
        matches!(err, PackedError::InvalidFooterCrc { .. }),
        "expected InvalidFooterCrc, got {err:?}"
    );
}

// ── packed partition encryption tests ────────────────────────────────

use nodedb_wal::crypto::SEGMENT_ENVELOPE_PREAMBLE_SIZE as SEGT_PREAMBLE_SIZE;

use super::super::columnar_segment::encrypt::SEGT_MAGIC;

#[test]
fn packed_partition_payload_encrypted_footer_plaintext() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("enc.ndpk");
    let kek = test_kek();

    let columns = vec![
        ("timestamp".to_string(), vec![1u8, 2, 3, 4]),
        ("value".to_string(), vec![10u8, 20, 30, 40]),
    ];
    write_packed(&path, &columns, None, &[], &test_meta(), Some(&kek)).unwrap();

    let data = std::fs::read(&path).unwrap();

    // NDPK footer magic still present at EOF (plaintext).
    let n = data.len();
    assert_eq!(&data[n - 4..], b"NDPK");

    // Footer is readable without KEK.
    let footer = read_footer(&path).unwrap();
    assert!(footer.payload_encrypted);
    assert_eq!(footer.column_ranges.len(), 2);

    // Payload starts with SEGT magic.
    let footer_len = {
        let bytes: [u8; 4] = data[n - PACKED_TAIL_SIZE..n - PACKED_TAIL_SIZE + 4]
            .try_into()
            .unwrap();
        u32::from_le_bytes(bytes) as usize
    };
    let payload_end = n - PACKED_TAIL_SIZE - footer_len;
    assert_eq!(&data[..4], &SEGT_MAGIC, "payload must start with SEGT");
    assert!(
        payload_end > SEGT_PREAMBLE_SIZE,
        "payload must include preamble + ciphertext"
    );
}

#[test]
fn packed_partition_read_column_decrypts() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("enc.ndpk");
    let kek = test_kek();

    let ts_data = vec![0xAAu8, 0xBB, 0xCC];
    let val_data = vec![0x11u8, 0x22];
    let columns = vec![
        ("timestamp".to_string(), ts_data.clone()),
        ("value".to_string(), val_data.clone()),
    ];
    write_packed(&path, &columns, None, &[], &test_meta(), Some(&kek)).unwrap();

    let footer = read_footer(&path).unwrap();
    assert!(footer.payload_encrypted);

    let ts_read = read_column(&path, &footer, "timestamp", Some(&kek)).unwrap();
    assert_eq!(ts_read, ts_data);

    let val_read = read_column(&path, &footer, "value", Some(&kek)).unwrap();
    assert_eq!(val_read, val_data);
}

#[test]
fn read_column_rejects_footer_len_exceeding_file_bytes() {
    let mut data = vec![0u8; PACKED_TAIL_SIZE + 4];
    let n = data.len();
    data[n - PACKED_TAIL_SIZE..n - PACKED_TAIL_SIZE + 4].copy_from_slice(&100u32.to_le_bytes());
    let footer = PackedFooter {
        column_ranges: HashMap::new(),
        sparse_index_range: None,
        schema: vec![],
        meta: test_meta(),
        payload_encrypted: false,
    };
    let err = read_column_from_bytes(&data, &footer, 0, 1, None).unwrap_err();
    assert!(matches!(err, PackedError::Corrupt(_)));
}
