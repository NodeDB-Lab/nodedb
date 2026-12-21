use super::*;
use nodedb_wal::WalReader;
use nodedb_wal::crypto::WalEncryptionKey;
use nodedb_wal::writer::{WalWriter, WalWriterConfig};

const ALIGN: usize = 4096;

fn key() -> WalEncryptionKey {
    WalEncryptionKey::from_bytes(&[0x5A; 32]).expect("test key")
}

/// A segment holding one `Put` per LSN in `1..=records`, one batch each.
fn segment(records: u64, key: Option<WalEncryptionKey>) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal-00000000000000000001.seg");
    let mut writer = WalWriter::open_without_direct_io(&path).unwrap();
    if let Some(key) = key {
        writer.set_encryption_key(key).unwrap();
    }
    for i in 1..=records {
        let lsn = writer
            .append(
                RecordType::Put as u32,
                1,
                0,
                0,
                format!("row-{i}").as_bytes(),
            )
            .unwrap();
        assert_eq!(lsn, i);
        writer.sync().unwrap();
    }
    drop(writer);
    std::fs::read(&path).unwrap()
}

/// Write `bytes` as a segment file and read every record back.
fn reopen(bytes: &[u8], ring: Option<&KeyRing>) -> (tempfile::TempDir, Vec<WalRecord>) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal-00000000000000000001.seg");
    std::fs::write(&path, bytes).unwrap();
    let records = WalReader::open(&path, ring)
        .unwrap()
        .records()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    (dir, records)
}

fn lsns(records: &[WalRecord]) -> Vec<u64> {
    records.iter().map(|r| r.header.lsn).collect()
}

#[test]
fn a_cut_at_six_reopens_with_exactly_one_through_six() {
    let bytes = segment(10, None);
    let cut = cut_segment("seg", &bytes, 6, &[], None, ALIGN).unwrap();
    assert_eq!(cut.last_lsn, Some(6));
    assert_eq!(cut.dropped_records, 4);
    assert_eq!(
        cut.bytes.len() % ALIGN,
        0,
        "the cut ends on a block boundary"
    );

    let (dir, records) = reopen(&cut.bytes, None);
    assert_eq!(lsns(&records), (1..=6).collect::<Vec<_>>());
    assert_eq!(records[5].payload, b"row-6");

    let path = dir.path().join("wal-00000000000000000001.seg");
    let info = nodedb_wal::recovery::recover(&path).unwrap();
    assert_eq!(info.last_lsn, 6);
    assert_eq!(
        info.end_offset,
        cut.bytes.len() as u64,
        "a writer resumes after the padding, never inside a kept record"
    );
    let writer = WalWriter::open(
        &path,
        WalWriterConfig {
            use_direct_io: false,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(writer.next_lsn(), 7);
}

#[test]
fn a_cut_keeps_the_preamble_of_an_encrypted_segment() {
    let bytes = segment(10, Some(key()));
    let cut = cut_segment("seg", &bytes, 4, &[], None, ALIGN).unwrap();
    let ring = KeyRing::new(key());
    let (_dir, records) = reopen(&cut.bytes, Some(&ring));
    assert_eq!(lsns(&records), vec![1, 2, 3, 4]);
    assert_eq!(records[3].payload, b"row-4");
}

#[test]
fn a_cut_past_the_last_record_keeps_every_record() {
    let bytes = segment(5, None);
    let cut = cut_segment("seg", &bytes, 99, &[], None, ALIGN).unwrap();
    assert_eq!(cut.dropped_records, 0);
    let (_dir, records) = reopen(&cut.bytes, None);
    assert_eq!(lsns(&records), (1..=5).collect::<Vec<_>>());
}

#[test]
fn refused_writes_get_markers_above_the_target() {
    let bytes = segment(10, None);
    let cut = cut_segment("seg", &bytes, 6, &[3], None, ALIGN).unwrap();
    assert_eq!(cut.last_lsn, Some(7));
    let (_dir, records) = reopen(&cut.bytes, None);
    assert_eq!(lsns(&records), (1..=7).collect::<Vec<_>>());
    let filters = nodedb_wal::extract_replay_filters(&records).unwrap();
    assert!(
        filters.aborted.contains(3),
        "replay drops the refused write"
    );
    assert!(!filters.aborted.contains(6));
}

#[test]
fn a_scan_reads_anchors_aborts_and_the_last_lsn() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal-00000000000000000001.seg");
    let mut writer = WalWriter::open_without_direct_io(&path).unwrap();
    writer.set_encryption_key(key()).unwrap();
    writer
        .append(RecordType::Put as u32, 1, 0, 0, b"a")
        .unwrap();
    writer
        .append(
            RecordType::TimeAnchor as u32,
            0,
            0,
            0,
            &TimeAnchorPayload::new(1_000).to_bytes(),
        )
        .unwrap();
    writer
        .append(
            RecordType::WriteAborted as u32,
            0,
            0,
            0,
            &WriteAbortedPayload::new(1).to_bytes(),
        )
        .unwrap();
    writer
        .append(
            RecordType::TimeAnchor as u32,
            0,
            0,
            0,
            &TimeAnchorPayload::new(2_000).to_bytes(),
        )
        .unwrap();
    writer.sync().unwrap();
    drop(writer);
    let bytes = std::fs::read(&path).unwrap();
    let ring = KeyRing::new(key());

    let scan = scan_segment("seg", &bytes, Some(&ring)).unwrap();
    assert_eq!(scan.last_lsn, Some(4));
    assert_eq!(
        scan.anchors,
        vec![LsnTimeAnchor::new(2, 1_000), LsnTimeAnchor::new(4, 2_000)]
    );
    assert_eq!(
        scan.aborts,
        vec![AbortMarker {
            marker_lsn: 3,
            aborted_lsn: 1
        }]
    );
}

#[test]
fn a_scan_stops_at_damage() {
    let mut bytes = segment(6, None);
    let tail = bytes.len() - 3;
    bytes[tail] ^= 0xFF;
    let scan = scan_segment("seg", &bytes, None).unwrap();
    assert_eq!(scan.last_lsn, Some(5));
    assert_eq!(scan_segment("seg", &[], None).unwrap().last_lsn, None);
}

/// Where each record of `bytes` starts.
fn record_starts(bytes: &[u8]) -> Vec<usize> {
    let (preamble, frames) = Frames::open(bytes).unwrap();
    let mut starts = vec![Frames::records_start(preamble.as_ref())];
    starts.extend(frames.map(|frame| frame.end));
    starts.pop();
    starts
}

/// Declare `version` in the header of the record that starts at `start`,
/// leaving its checksum as it was: a damaged header.
fn set_format_version(bytes: &mut [u8], start: usize, version: u16) {
    let head: &[u8; HEADER_SIZE] = bytes[start..start + HEADER_SIZE].try_into().unwrap();
    let mut header = RecordHeader::from_bytes(head);
    header.format_version = version;
    bytes[start..start + HEADER_SIZE].copy_from_slice(&header.to_bytes());
}

/// Seal the record that starts at `start` in format `version`, the way
/// another build writes one: declare it and recompute the checksum.
fn reseal_with_version(bytes: &mut [u8], start: usize, version: u16) {
    let head: &[u8; HEADER_SIZE] = bytes[start..start + HEADER_SIZE].try_into().unwrap();
    let mut header = RecordHeader::from_bytes(head);
    header.format_version = version;
    let payload_start = start + HEADER_SIZE;
    let payload = &bytes[payload_start..payload_start + header.payload_len as usize];
    header.crc32c = header.compute_checksum(payload);
    bytes[start..payload_start].copy_from_slice(&header.to_bytes());
}

fn assert_format_gap<T: std::fmt::Debug>(result: Result<T, RestoreError>, version: u16) {
    match result {
        Err(RestoreError::Wal(WalError::SegmentFormatVersion {
            path,
            version: found,
            supported,
        })) => {
            assert_eq!(path, "seg");
            assert_eq!(found, version);
            assert_eq!(supported, nodedb_wal::record::WAL_FORMAT_VERSION);
        }
        other => panic!("expected a format gap, got {other:?}"),
    }
}

/// An archive from another build holds intact records. Reading it as an
/// empty segment would drop all of them without an error.
#[test]
fn an_archive_in_another_format_is_refused_not_read_as_empty() {
    let mut bytes = segment(3, None);
    let starts = record_starts(&bytes);
    for &start in &starts {
        reseal_with_version(
            &mut bytes,
            start,
            nodedb_wal::record::WAL_FORMAT_VERSION + 1,
        );
    }

    assert_format_gap(
        scan_segment("seg", &bytes, None),
        nodedb_wal::record::WAL_FORMAT_VERSION + 1,
    );
    assert_format_gap(
        cut_segment("seg", &bytes, 3, &[], None, ALIGN),
        nodedb_wal::record::WAL_FORMAT_VERSION + 1,
    );
}

/// A flipped bit in the first record's version field is damage to this
/// build's record. The walk ends there without refusing the segment as
/// another build's.
#[test]
fn a_flipped_first_version_bit_stops_the_walk() {
    let mut bytes = segment(3, None);
    let starts = record_starts(&bytes);
    set_format_version(
        &mut bytes,
        starts[0],
        nodedb_wal::record::WAL_FORMAT_VERSION ^ 0x0100,
    );

    let scan = scan_segment("seg", &bytes, None).unwrap();
    assert_eq!(scan.last_lsn, None);
}

#[test]
fn a_version_mismatch_after_the_first_record_stops_the_walk() {
    let mut bytes = segment(3, None);
    let starts = record_starts(&bytes);
    set_format_version(
        &mut bytes,
        starts[1],
        nodedb_wal::record::WAL_FORMAT_VERSION + 1,
    );

    let scan = scan_segment("seg", &bytes, None).unwrap();
    assert_eq!(scan.last_lsn, Some(1));
}

#[test]
fn a_zeroed_first_version_stops_the_walk() {
    let mut bytes = segment(3, None);
    let starts = record_starts(&bytes);
    set_format_version(&mut bytes, starts[0], 0);

    let scan = scan_segment("seg", &bytes, None).unwrap();
    assert_eq!(scan.last_lsn, None);
}
