use super::*;

fn stream_ref() -> RedoStreamRef {
    RedoStreamRef {
        stream: RedoStreamId::Session {
            vshard: 3,
            idempotency_key: 9,
        },
        len: 7,
        chunks: vec![
            RedoChunkRef {
                index: 0,
                first_lsn: 10,
                last_lsn: 11,
                len: 4,
                crc: chunk_crc(b"abcd"),
            },
            RedoChunkRef {
                index: 1,
                first_lsn: 14,
                last_lsn: 14,
                len: 3,
                crc: chunk_crc(b"efg"),
            },
        ],
        publish_position: None,
        entry: None,
        stamp_floor: Some(5),
        keys: RedoStreamKeys::Declared(super::super::stream_keys::DeclaredStreamKeys {
            reads: vec!["ledger".into()],
            sum_collections: vec!["totals".into()],
            sync_streams: vec![super::super::stream_keys::RedoSyncStream {
                producer_id: 7,
                stream_id: 42,
            }],
            graph: true,
            crdt: false,
        }),
    }
}

#[test]
fn a_marker_round_trips_its_reference() {
    let reference = stream_ref();
    let record = reference.marker(None, None, Vec::new()).expect("marker");
    let bytes = record.to_bytes().expect("encode record");
    let decoded = RedoRecord::from_bytes(&bytes).expect("decode record");
    assert_eq!(
        RedoStreamRef::of(&decoded).expect("ref"),
        Some(reference.clone())
    );
    assert_eq!(
        RedoStreamRef::of_marker(&decoded).expect("marker"),
        Some(reference)
    );
}

#[test]
fn a_record_with_content_is_no_marker() {
    let reference = stream_ref();
    let mut record = reference.marker(None, None, Vec::new()).expect("marker");
    record.ops.push(RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload: vec![1],
    });
    assert!(RedoStreamRef::of_marker(&record).expect("decode").is_none());
    assert!(RedoStreamRef::of(&record).expect("decode").is_some());
    record.ops.remove(0);
    assert!(RedoStreamRef::of(&record).expect("decode").is_none());
}

#[test]
fn the_shape_check_refuses_a_gap_a_wrong_length_and_a_wrong_order() {
    let reference = stream_ref();
    reference.check_shape().expect("whole");
    let mut gap = reference.clone();
    gap.chunks[1].index = 2;
    assert!(gap.check_shape().is_err());
    let mut short = reference.clone();
    short.len = 9;
    assert!(short.check_shape().is_err());
    let mut backwards = reference;
    backwards.chunks[1].first_lsn = 11;
    assert!(backwards.check_shape().is_err());
}

#[test]
fn a_chunk_read_back_must_match_its_length_and_checksum() {
    let reference = stream_ref();
    let chunk = reference.chunks[0];
    chunk.check(reference.stream, b"abcd").expect("matches");
    assert!(chunk.check(reference.stream, b"abc").is_err());
    assert!(chunk.check(reference.stream, b"abce").is_err());
}

#[test]
fn store_in_replaces_the_reference() {
    let reference = stream_ref();
    let mut record = reference.marker(None, None, Vec::new()).expect("marker");
    let mut moved = reference;
    moved.publish_position = Some(PublishPosition {
        partition: 3,
        epoch: 2,
        index: 40,
    });
    moved.store_in(&mut record).expect("store");
    assert_eq!(RedoStreamRef::of(&record).expect("ref"), Some(moved));
}
