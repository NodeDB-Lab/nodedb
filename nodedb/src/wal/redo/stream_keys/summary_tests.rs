use super::*;

#[test]
fn the_keys_round_trip_through_msgpack() {
    let declared = RedoStreamKeys::Declared(DeclaredStreamKeys {
        reads: vec!["".into(), "ledger".into()],
        sum_collections: vec!["totals".into()],
        sync_streams: vec![RedoSyncStream {
            producer_id: 7,
            stream_id: 42,
        }],
        graph: true,
        crdt: true,
    });
    for keys in [declared, RedoStreamKeys::Unbounded] {
        let bytes = zerompk::to_msgpack_vec(&keys).expect("encode");
        let decoded: RedoStreamKeys = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, keys);
    }
}

#[test]
fn producer_zero_names_no_stream() {
    let provenance = |producer_id| SyncProvenance {
        producer_id,
        epoch: 1,
        stream_id: 42,
        seq: 1,
    };
    assert_eq!(RedoSyncStream::of(&provenance(0)), None);
    assert_eq!(
        RedoSyncStream::of(&provenance(7)),
        Some(RedoSyncStream {
            producer_id: 7,
            stream_id: 42,
        })
    );
}

/// The marker keys the base binary wrote, before the `crdt` slot.
#[derive(zerompk::ToMessagePack)]
struct PreCrdtKeys {
    reads: Vec<String>,
    sum_collections: Vec<String>,
    sync_streams: Vec<RedoSyncStream>,
    graph: bool,
}

#[derive(zerompk::ToMessagePack)]
enum PreCrdtStreamKeys {
    Declared(PreCrdtKeys),
    #[allow(dead_code)]
    Unbounded,
}

#[test]
fn keys_written_before_the_crdt_slot_decode_with_crdt_false() {
    let old = PreCrdtStreamKeys::Declared(PreCrdtKeys {
        reads: vec!["ledger".into()],
        sum_collections: vec!["totals".into()],
        sync_streams: vec![RedoSyncStream {
            producer_id: 7,
            stream_id: 42,
        }],
        graph: true,
    });
    let bytes = zerompk::to_msgpack_vec(&old).expect("encode");
    let decoded: RedoStreamKeys = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(
        decoded,
        RedoStreamKeys::Declared(DeclaredStreamKeys {
            reads: vec!["ledger".into()],
            sum_collections: vec!["totals".into()],
            sync_streams: vec![RedoSyncStream {
                producer_id: 7,
                stream_id: 42,
            }],
            graph: true,
            crdt: false,
        })
    );
}
