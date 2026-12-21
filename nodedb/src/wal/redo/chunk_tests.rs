use super::*;

/// A mirror's Calvin stream never equals a local stream with the same
/// numbers, and a local or session stream stays as it is.
#[test]
fn only_a_mirrors_calvin_stream_moves() {
    let calvin = RedoStreamId::Calvin {
        vshard: 1,
        epoch: 9,
        position: 4,
        attempt: 2,
    };
    assert_eq!(calvin.in_mirror(None), calvin);
    let mirrored = calvin.in_mirror(Some(1024));
    assert_ne!(mirrored, calvin);
    assert_eq!(mirrored.vshard(), 1);
    assert_eq!(
        mirrored.calvin_position().map(|at| at.mirror_database),
        Some(Some(1024))
    );
    let session = RedoStreamId::Session {
        vshard: 1,
        idempotency_key: 7,
    };
    assert_eq!(session.in_mirror(Some(1024)), session);
    assert_eq!(session.calvin_position(), None);
}

#[test]
fn a_chunk_record_round_trips() {
    let record = RedoChunkRecord::Piece(RedoChunkPiece {
        header: RedoChunkHeader {
            stream: RedoStreamId::Session {
                vshard: 3,
                idempotency_key: 0xAB,
            },
            group_id: 2,
            term: 5,
            len: 10,
            index: 1,
        },
        piece: 0,
        pieces: 2,
        bytes: vec![1, 2, 3],
    });
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(RedoChunkRecord::from_bytes(&bytes).expect("decode"), record);
    let closed = RedoChunkRecord::Closed {
        stream: RedoStreamId::Calvin {
            vshard: 1,
            epoch: 9,
            position: 4,
            attempt: 2,
        },
    };
    let bytes = closed.to_bytes().expect("encode");
    assert_eq!(RedoChunkRecord::from_bytes(&bytes).expect("decode"), closed);
    let mirrored = RedoChunkRecord::Closed {
        stream: RedoStreamId::MirrorCalvin {
            mirror_database: 1024,
            vshard: 1,
            epoch: 9,
            position: 4,
            attempt: 2,
        },
    };
    let bytes = mirrored.to_bytes().expect("encode");
    assert_eq!(
        RedoChunkRecord::from_bytes(&bytes).expect("decode"),
        mirrored
    );
}
