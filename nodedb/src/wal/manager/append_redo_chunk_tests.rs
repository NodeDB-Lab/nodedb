use super::*;

fn placement() -> RedoChunkPlacement {
    RedoChunkPlacement {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(4),
        database_id: DatabaseId::DEFAULT,
    }
}

fn header() -> RedoChunkHeader {
    RedoChunkHeader {
        stream: RedoStreamId::Session {
            vshard: 4,
            idempotency_key: 77,
        },
        group_id: 1,
        term: 2,
        len: 0,
        index: 0,
    }
}

#[test]
fn a_chunk_past_the_record_limit_keys_only_its_last_piece() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let bytes: Vec<u8> = (0..wal.max_payload() * 2).map(|i| i as u8).collect();
    let mut head = header();
    head.len = bytes.len() as u64;
    let lsns = wal
        .append_redo_chunk(0xC0FFEE, placement(), head, &bytes)
        .expect("append");
    wal.sync().expect("sync");
    assert!(lsns.last > lsns.first);

    let records = wal.replay().expect("replay");
    let mut joined = Vec::new();
    let mut keys = Vec::new();
    for record in &records {
        let RedoChunkRecord::Piece(piece) =
            RedoChunkRecord::from_bytes(&record.payload).expect("decode")
        else {
            panic!("expected a piece");
        };
        assert_eq!(piece.pieces as usize, records.len());
        joined.extend_from_slice(&piece.bytes);
        keys.push(record.apply_key());
    }
    assert_eq!(joined, bytes);
    let (last, rest) = keys.split_last().expect("pieces");
    assert_eq!(*last, 0xC0FFEE);
    assert!(rest.iter().all(|key| *key == NO_APPLY_KEY));
}
