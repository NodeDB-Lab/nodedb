use super::*;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::RedoStreamId;
use crate::wal::manager::{RedoChunkPlacement, WalManager};
use crate::wal::redo::chunk::RedoChunkHeader;
use crate::wal::redo::frame::FrameBatcher;
use crate::wal::redo::stream_ref::chunk_crc;

fn placement() -> RedoChunkPlacement {
    RedoChunkPlacement {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(2),
        database_id: DatabaseId::DEFAULT,
    }
}

fn stream() -> RedoStreamId {
    RedoStreamId::Session {
        vshard: 2,
        idempotency_key: 31,
    }
}

/// Append `chunks` of `stream()`, with an unrelated record between each,
/// and return their reference.
fn append(wal: &WalManager, chunks: &[Vec<u8>]) -> RedoStreamRef {
    let len = chunks.iter().map(|chunk| chunk.len() as u64).sum();
    let mut refs = Vec::new();
    for (index, bytes) in (0u32..).zip(chunks) {
        let header = RedoChunkHeader {
            stream: stream(),
            group_id: 1,
            term: 1,
            len,
            index,
        };
        let lsns = wal
            .append_redo_chunk(100 + u64::from(index), placement(), header, bytes)
            .expect("append chunk");
        refs.push(RedoChunkRef {
            index,
            first_lsn: lsns.first.as_u64(),
            last_lsn: lsns.last.as_u64(),
            len: bytes.len() as u64,
            crc: chunk_crc(bytes),
        });
        wal.appender(0)
            .append_snapshot_installed(9)
            .expect("unrelated record");
    }
    wal.sync().expect("sync");
    RedoStreamRef {
        stream: stream(),
        len,
        chunks: refs,
        publish_position: None,
        entry: None,
        stamp_floor: None,
        keys: Default::default(),
    }
}

fn read_all(wal: &WalManager, reference: RedoStreamRef) -> crate::Result<Vec<Vec<u8>>> {
    let mut reader =
        RedoStreamReader::<nodedb_wal::LazyWalReader>::open(&wal.read_source(), reference)?;
    let mut out = Vec::new();
    while let Some(chunk) = reader.next_chunk()? {
        out.push(chunk);
    }
    Ok(out)
}

#[test]
fn every_chunk_reads_back_between_unrelated_records() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    // The middle chunk spans several WAL pieces.
    let big: Vec<u8> = (0..wal.max_payload() * 2).map(|i| i as u8).collect();
    let chunks = vec![b"first".to_vec(), big, b"last".to_vec()];
    let reference = append(&wal, &chunks);
    assert_eq!(read_all(&wal, reference).expect("read"), chunks);
}

#[test]
fn a_chunk_whose_checksum_or_length_differs_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let reference = append(&wal, &[b"abcd".to_vec(), b"ef".to_vec()]);
    let mut bad_crc = reference.clone();
    bad_crc.chunks[1].crc ^= 1;
    assert!(read_all(&wal, bad_crc).is_err());
    let mut bad_len = reference;
    bad_len.chunks[1].len = 3;
    bad_len.len = 7;
    assert!(read_all(&wal, bad_len).is_err());
}

/// The batcher over the WAL reader cuts the content into whole records,
/// though the chunks split records at arbitrary bytes.
#[test]
fn batches_over_the_wal_reader_hold_whole_records() {
    use crate::wal::RedoSubRecord;
    use crate::wal::redo::frame::{RedoFrameTag, RedoFrames, push_frame};
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("wal");
    let mut content = Vec::new();
    for byte in 0..30u8 {
        let op = RedoSubRecord {
            record_type: 7,
            payload: vec![byte; 70],
        };
        push_frame(&mut content, RedoFrameTag::Op, &op).expect("frame");
    }
    let chunks: Vec<Vec<u8>> = content.chunks(101).map(<[u8]>::to_vec).collect();
    let reference = append(&wal, &chunks);
    let reader = RedoStreamReader::<nodedb_wal::LazyWalReader>::open(&wal.read_source(), reference)
        .expect("open");
    let mut batcher = FrameBatcher::new(reader, 300);
    let mut joined = Vec::new();
    while let Some(batch) = batcher.next_batch().expect("batch") {
        assert!(RedoFrames::new(&batch).all(|frame| frame.is_ok()));
        joined.extend(batch);
    }
    assert_eq!(joined, content);
}
