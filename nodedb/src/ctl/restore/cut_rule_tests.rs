use nodedb_wal::WalReader;
use nodedb_wal::record::{
    NO_EVENT_SOURCE, RecordTarget, SurrogateAllocPayload, WalRecord, WriteAbortedPayload,
};
use nodedb_wal::writer::WalWriter;

use super::super::segment::{cut_segment, scan_segment};
use super::*;

const W: u64 = 100;

/// A segment of `(kind, vshard, commit_hlc, payload)` records from LSN 1.
fn segment(records: &[(RecordType, u32, u64, Vec<u8>)]) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal-00000000000000000001.seg");
    let mut writer = WalWriter::open_without_direct_io(&path).unwrap();
    for (kind, vshard_id, commit_hlc, payload) in records {
        let target = RecordTarget {
            record_type: *kind as u32,
            tenant_id: 1,
            vshard_id: *vshard_id,
            database_id: 0,
            event_source: NO_EVENT_SOURCE,
            commit_hlc: *commit_hlc,
            system_ordinal: nodedb_wal::NO_SYSTEM_ORDINAL,
        };
        writer.append_keyed(target, payload, 0).unwrap();
    }
    writer.sync().unwrap();
    drop(writer);
    std::fs::read(&path).unwrap()
}

fn records(bytes: &[u8]) -> Vec<WalRecord> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal-00000000000000000001.seg");
    std::fs::write(&path, bytes).unwrap();
    WalReader::open(&path, None)
        .unwrap()
        .records()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn rule() -> CutRule {
    CutRule {
        watermark: W,
        vshard_barrier: [(7, 5)].into_iter().collect(),
        node_barrier: 4,
        vshard_group: [(7, 2)].into_iter().collect(),
    }
}

/// A tombstone appended before its barrier survives the restore, however
/// far the node's clock ran past the watermark: it carries no clock.
#[test]
fn a_record_without_a_clock_is_split_at_its_barrier() {
    use RecordType::*;
    let bytes = segment(&[
        (CollectionTombstoned, 0, 0, b"tomb".to_vec()),
        (Put, 7, 50, b"kept write".to_vec()),
        (Checkpoint, 7, 0, b"ckpt".to_vec()),
        (Put, 7, 0, b"metadata group record stand-in".to_vec()),
        (Put, 7, 150, b"dropped write".to_vec()),
        (CollectionTombstoned, 0, 0, b"late tomb".to_vec()),
        (Checkpoint, 7, 0, b"late ckpt".to_vec()),
        (
            SurrogateAlloc,
            7,
            0,
            SurrogateAllocPayload::new(9).to_bytes().to_vec(),
        ),
    ]);
    let scan = scan_cut("seg", &bytes, &rule(), 8, 0).unwrap();
    // LSN 1 tombstone (before the node barrier 4), 2 write (below W),
    // 3 checkpoint (before vShard 7's barrier 5) and 4 (unclocked, before
    // barrier 5) are kept. 5 write, 6 tombstone and 7 checkpoint go.
    assert_eq!(scan.max_kept, Some(4));
    assert_eq!(scan.first_dropped, Some(5));
    assert_eq!(scan.dropped, [5, 6, 7]);
    assert_eq!(
        scan.marks,
        [((2, 1), 50)]
            .into_iter()
            .collect::<HashMap<(u64, u64), u64>>()
    );
    assert_eq!(
        scan_segment("seg", &bytes, None).unwrap().surrogate_hwm,
        Some(9)
    );

    let cut = cut_segment("seg", &bytes, 4, &[], Some(9), 4096).unwrap();
    let kept = records(&cut.bytes);
    let lsns: Vec<u64> = kept.iter().map(|r| r.header.lsn).collect();
    assert_eq!(lsns, [1, 2, 3, 4, 5]);
    let reservation = &kept[4];
    assert_eq!(
        RecordType::from_raw(reservation.logical_record_type()),
        Some(SurrogateAlloc)
    );
    assert_eq!(
        SurrogateAllocPayload::from_bytes(&reservation.payload)
            .unwrap()
            .hi,
        9
    );
}

#[test]
fn markers_and_anchors_never_move_the_target() {
    use RecordType::*;
    let bytes = segment(&[
        (Put, 7, 50, b"kept".to_vec()),
        (
            WriteAborted,
            7,
            0,
            WriteAbortedPayload::new(1).to_bytes().to_vec(),
        ),
    ]);
    let scan = scan_cut("seg", &bytes, &rule(), 9, 0).unwrap();
    assert_eq!(scan.max_kept, Some(1));
    assert!(scan.dropped.is_empty());
}

/// A segment whose first record is in another WAL format is refused. Read
/// as empty, it would report that no record of the restore point exists.
#[test]
fn a_segment_in_another_format_is_refused_not_read_as_empty() {
    let mut bytes = segment(&[(RecordType::Put, 7, 50, b"kept".to_vec())]);
    let head: &[u8; nodedb_wal::record::HEADER_SIZE] =
        bytes[..nodedb_wal::record::HEADER_SIZE].try_into().unwrap();
    let mut header = nodedb_wal::record::RecordHeader::from_bytes(head);
    header.format_version = nodedb_wal::record::WAL_FORMAT_VERSION + 1;
    let payload_end = nodedb_wal::record::HEADER_SIZE + header.payload_len as usize;
    header.crc32c = header.compute_checksum(&bytes[nodedb_wal::record::HEADER_SIZE..payload_end]);
    bytes[..nodedb_wal::record::HEADER_SIZE].copy_from_slice(&header.to_bytes());

    match scan_cut("seg", &bytes, &rule(), 9, 0) {
        Err(RestoreError::Wal(nodedb_wal::WalError::SegmentFormatVersion {
            path,
            version,
            ..
        })) => {
            assert_eq!(path, "seg");
            assert_eq!(version, nodedb_wal::record::WAL_FORMAT_VERSION + 1);
        }
        other => panic!("expected a format gap, got {other:?}"),
    }
}
