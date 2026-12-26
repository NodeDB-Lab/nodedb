use super::*;
use crate::event::EventSource;
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::manager::{RedoChunkPlacement, WalManager};
use crate::wal::redo::chunk::{RedoChunkHeader, RedoStreamId};
use crate::wal::redo::frame::{RedoContentHeader, RedoFrameTag, push_frame};
use crate::wal::redo::record::RedoSubRecord;
use crate::wal::redo::stream_ref::{RedoChunkRef, chunk_crc};

fn stream() -> RedoStreamId {
    RedoStreamId::Session {
        vshard: 2,
        idempotency_key: 55,
    }
}

fn ops() -> Vec<RedoSubRecord> {
    (0..6u8)
        .map(|byte| RedoSubRecord {
            record_type: 7,
            payload: vec![byte; 40],
        })
        .collect()
}

fn content() -> Vec<u8> {
    let header = RedoContentHeader {
        version: 1,
        calvin_stamp: None,
        cross_shard_applied: None,
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    let mut out = Vec::new();
    push_frame(&mut out, RedoFrameTag::Header, &header).expect("header");
    for op in ops() {
        push_frame(&mut out, RedoFrameTag::Op, &op).expect("op");
    }
    out
}

/// Append the content as chunks of 100 bytes and return its reference.
fn append_chunks(wal: &WalManager, content: &[u8]) -> RedoStreamRef {
    let placement = RedoChunkPlacement {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(2),
        database_id: DatabaseId::DEFAULT,
    };
    let mut chunks = Vec::new();
    for (index, bytes) in (0u32..).zip(content.chunks(100)) {
        let header = RedoChunkHeader {
            stream: stream(),
            group_id: 1,
            term: 1,
            len: content.len() as u64,
            index,
        };
        let lsns = wal
            .append_redo_chunk(10 + u64::from(index), placement, header, bytes)
            .expect("chunk");
        chunks.push(RedoChunkRef {
            index,
            first_lsn: lsns.first.as_u64(),
            last_lsn: lsns.last.as_u64(),
            len: bytes.len() as u64,
            crc: chunk_crc(bytes),
        });
    }
    RedoStreamRef {
        stream: stream(),
        len: content.len() as u64,
        chunks,
        publish_position: None,
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    }
}

fn append_marker(wal: &WalManager, reference: &RedoStreamRef) -> Lsn {
    let marker = reference.marker(None, None, Vec::new()).expect("marker");
    wal.appender(99)
        .with_event_source(EventSource::User)
        .append_transaction_redo(
            TenantId::new(1),
            VShardId::new(2),
            DatabaseId::DEFAULT,
            &marker,
        )
        .expect("marker record")
}

/// The record at `lsn` of `records`, and what it installs.
fn installed_at(
    wal: &WalManager,
    records: &[WalRecord],
    lsn: Lsn,
) -> (WalRecord, Option<RedoRecord>) {
    let record = records
        .iter()
        .find(|record| record.header.lsn == lsn.as_u64())
        .expect("marker record read back")
        .clone();
    let marker = RedoRecord::from_bytes(&record.payload).expect("decode");
    let reference = RedoStreamRef::of_marker(&marker)
        .expect("ref")
        .expect("a marker");
    let mut fetch = |reference: &RedoStreamRef| wal.fetch_stream_content(reference);
    let installed = StreamContents::new(records, &mut fetch)
        .installed(&marker, &reference)
        .expect("installed");
    (record, installed)
}

/// A read hands the marker out as stored, so its checksum holds, and the
/// contents rebuild what it installs from the chunk records.
#[test]
fn a_marker_reads_back_as_stored_and_installs_its_content() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append_chunks(&wal, &content());
    assert!(reference.chunks.len() > 2);
    let marker = append_marker(&wal, &reference);
    wal.sync().expect("sync");

    let records = wal.replay().expect("replay");
    let (record, installed) = installed_at(&wal, &records, marker);
    record.verify_checksum().expect("the stored marker checks");
    assert_eq!(
        markers_in(&records).expect("markers"),
        vec![(marker.as_u64(), reference)]
    );
    assert_eq!(installed.expect("content").ops, ops());
}

/// A read that starts past the chunks reads them from disk.
#[test]
fn a_read_from_the_marker_fetches_the_chunks_from_disk() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append_chunks(&wal, &content());
    let marker = append_marker(&wal, &reference);
    wal.sync().expect("sync");

    let records = wal.replay_from(marker).expect("replay");
    let (_, installed) = installed_at(&wal, &records, marker);
    assert_eq!(installed.expect("content").ops, ops());
}

/// Truncation past a checkpoint that passed the marker removes the
/// chunks. The marker then installs nothing a reader replays: every
/// engine holds what it installed.
#[test]
fn a_marker_whose_chunks_lie_below_the_retained_floor_installs_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append_chunks(&wal, &content());
    wal.sync().expect("sync");
    wal.seal_active_segment().expect("seal the chunk segment");
    let marker = append_marker(&wal, &reference);
    wal.sync().expect("sync");
    let deleted = wal.truncate_before(marker).expect("truncate");
    assert!(deleted.segments_deleted > 0);

    let records = wal.replay().expect("replay");
    let (_, installed) = installed_at(&wal, &records, marker);
    assert!(installed.is_none());
}

/// A checkpoint hold keeps the chunks through a truncation whose
/// checkpoint does not pass the marker.
#[test]
fn the_chunks_stay_until_a_checkpoint_passes_the_marker() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append_chunks(&wal, &content());
    wal.sync().expect("sync");
    wal.seal_active_segment().expect("seal the chunk segment");
    let marker = append_marker(&wal, &reference);
    wal.sync().expect("sync");
    let first = Lsn::new(reference.first_lsn().expect("chunks"));
    wal.floor_holds().hold_until_checkpoint(first, marker);

    let kept = wal.truncate_before(marker).expect("truncate");
    assert_eq!(kept.segments_deleted, 0, "the marker is not checkpointed");
    let records = wal.replay().expect("replay");
    let (_, installed) = installed_at(&wal, &records, marker);
    assert_eq!(installed.expect("content").ops, ops());

    let past = Lsn::new(marker.as_u64() + 1);
    let removed = wal.truncate_before(past).expect("truncate");
    assert!(removed.segments_deleted > 0);
    assert_eq!(wal.floor_holds().lowest(), None);
}

/// A read whose LSN window starts mid-chunk (missing leading piece 0) or
/// ends mid-chunk (missing trailing pieces) falls back to `fetch` instead of
/// reporting corruption.
#[test]
fn a_read_straddling_a_chunk_falls_back_to_fetch() {
    use crate::wal::redo::chunk::{RedoChunkHeader, RedoChunkPiece, RedoChunkRecord};
    use nodedb_wal::record::WalRecordArgs;

    let piece_bytes = |chunk_idx: u32, piece: u32, pieces: u32, data: &[u8]| {
        let rec = RedoChunkRecord::Piece(RedoChunkPiece {
            header: RedoChunkHeader {
                stream: stream(),
                group_id: 1,
                term: 1,
                len: 6,
                index: chunk_idx,
            },
            piece,
            pieces,
            bytes: data.to_vec(),
        });
        let payload = rec.to_bytes().expect("encode piece");
        WalRecord::new(WalRecordArgs {
            record_type: RecordType::RedoChunk as u32,
            lsn: 10 + u64::from(piece),
            tenant_id: 1,
            vshard_id: 2,
            database_id: 0,
            payload,
            encryption_key: None,
            preamble_bytes: None,
        })
        .expect("wal record")
    };

    let p0 = piece_bytes(0, 0, 2, b"abc");
    let p1 = piece_bytes(0, 1, 2, b"def");
    let reference = RedoStreamRef {
        stream: stream(),
        len: 6,
        chunks: vec![RedoChunkRef {
            index: 0,
            first_lsn: 10,
            last_lsn: 11,
            len: 6,
            crc: chunk_crc(b"abcdef"),
        }],
        publish_position: None,
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    };

    // Missing leading piece (starts at LSN 11).
    let tail_only: BTreeMap<u64, &WalRecord> = BTreeMap::from([(11, &p1)]);
    assert_eq!(joined_in(&tail_only, &reference).expect("tail"), None);

    // Missing trailing piece (ends at LSN 10).
    let head_only: BTreeMap<u64, &WalRecord> = BTreeMap::from([(10, &p0)]);
    assert_eq!(joined_in(&head_only, &reference).expect("head"), None);

    // Full chunk present succeeds.
    let full: BTreeMap<u64, &WalRecord> = BTreeMap::from([(10, &p0), (11, &p1)]);
    assert_eq!(
        joined_in(&full, &reference).expect("full"),
        Some(b"abcdef".to_vec())
    );
}
