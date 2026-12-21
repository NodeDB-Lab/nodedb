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
