use super::*;

#[test]
fn a_bound_kv_put_decodes_and_an_unbound_or_retired_one_does_not() {
    let bound = zerompk::to_msgpack_vec(&(
        "kv_put",
        "c",
        vec![1u8],
        vec![2u8],
        0u64,
        None::<u64>,
        7u32,
        Declared::new(),
    ))
    .expect("encode");
    assert!(decode_kv_put_event_fields(&bound).is_some());
    let unbound = zerompk::to_msgpack_vec(&(
        "kv_put",
        "c",
        vec![1u8],
        vec![2u8],
        0u64,
        None::<u64>,
        0u32,
        Declared::new(),
    ))
    .expect("encode");
    assert!(decode_kv_put_event_fields(&unbound).is_none());
    let retired =
        zerompk::to_msgpack_vec(&("kv_put", "c", vec![1u8], vec![2u8], 0u64)).expect("encode");
    assert!(decode_kv_put_event_fields(&retired).is_none());
}

/// The live write stores `1.005` under `DECIMAL(5,2)` as `1.01`, and its
/// event carries that stored value. A catchup replay of its record
/// carries the same row image.
#[test]
fn a_replayed_kv_put_carries_the_value_the_live_write_stored() {
    use crate::event::types::EventSource;
    use crate::event::wal_replay_scope::RowSources;
    use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
    use nodedb_physical::physical_plan::DeclaredColumn;

    let declared = vec![DeclaredColumn::from_declared("value", "DECIMAL(5,2)").expect("decimal")];
    let record = zerompk::to_msgpack_vec(&(
        "kv_put",
        "c",
        b"k".to_vec(),
        b"1.005".to_vec(),
        0u64,
        None::<u64>,
        7u32,
        declared.clone(),
    ))
    .expect("encode");
    let scope = ReplayScope {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        lsn: Lsn::new(42),
        sources: RowSources::uniform(EventSource::User),
        commit_hlc: None,
    };
    let mut sequence = 0;
    let event = parse_kv_put_family(&record, &scope, &mut sequence).expect("a KV put event");

    let live_stored =
        crate::data::executor::handlers::kv::declared_body::coerce_kv_body(b"1.005", &declared)
            .expect("re-types");
    assert_eq!(
        &*live_stored, b"1.01",
        "the live write stores the fitted value"
    );
    let live_image =
        nodedb_query::msgpack_scan::kv_row_msgpack("k", &live_stored).expect("live image");
    assert_eq!(event.new_value.as_deref(), Some(live_image.as_slice()));
    assert!(event.image_fault.is_none());
}

#[test]
fn a_kv_batch_put_decodes_only_with_one_bound_surrogate_per_entry() {
    let entries: KvEntries = vec![(vec![1], vec![2]), (vec![3], vec![4])];
    let encode_current = |surrogates: Vec<u32>| {
        zerompk::to_msgpack_vec(&(
            "kv_batch_put",
            "c",
            &entries,
            vec![60_000u64, 0u64],
            vec![Some(1_000u64), None],
            surrogates,
            Declared::new(),
        ))
        .expect("encode")
    };
    assert!(decode_kv_batch_put_event_fields(&encode_current(vec![5, 6])).is_some());
    assert!(decode_kv_batch_put_event_fields(&encode_current(vec![5, 0])).is_none());
    assert!(decode_kv_batch_put_event_fields(&encode_current(vec![5])).is_none());

    let legacy = zerompk::to_msgpack_vec(&(
        "kv_batch_put",
        "c",
        &entries,
        0u64,
        None::<u64>,
        vec![5u32, 6u32],
        Declared::new(),
    ))
    .expect("encode legacy");
    assert!(decode_kv_batch_put_event_fields(&legacy).is_some());
}
