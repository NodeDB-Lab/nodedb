use super::*;
use crate::event::WriteOp;

fn event(row_id: RowId, fault: Option<ImageFault>) -> WriteEvent {
    WriteEvent {
        sequence: 0,
        collection: Arc::from("orders"),
        op: WriteOp::BulkInsert { count: 3 },
        row_id,
        lsn: Lsn::new(42),
        record: Some(RecordPosition {
            lsn: Lsn::new(42),
            occurrence: 2,
        }),
        database_id: DatabaseId::new(3),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(17),
        source: EventSource::Trigger,
        new_value: Some(Arc::from(vec![1u8, 2].as_slice())),
        old_value: None,
        system_time_ms: Some(10),
        valid_time_ms: None,
        valid_interval: Some((100, 200)),
        user_id: Some(Arc::from("alice")),
        statement_digest: None,
        commit_hlc: Some(77),
        image_fault: fault,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn every_held_event_round_trips() {
    let rows = [
        RowId::row(RowIdentity::from_user_key("o1")),
        RowId::Batch,
        RowId::edge(
            EdgeEndpoints {
                src: "a",
                src_surrogate: Surrogate::new(5),
                dst: "b",
                dst_surrogate: Surrogate::new(6),
            },
            "knows",
        ),
        RowId::Heartbeat,
    ];
    let faults = [
        None,
        Some(ImageFault::New),
        Some(ImageFault::Old),
        Some(ImageFault::Both),
    ];
    for (row, fault) in rows.into_iter().zip(faults) {
        let original = event(row, fault);
        let spooled = SpooledEvent::from(&original);
        assert!(held_event_weight(&original) > 0);
        let bytes = zerompk::to_msgpack_vec(&spooled).expect("encode");
        let decoded: SpooledEvent = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(decoded, spooled);
        let back = decoded.into_event().expect("event");
        assert_eq!(format!("{back:?}"), format!("{original:?}"));
    }
}

#[test]
fn an_unknown_source_does_not_decode() {
    let mut spooled = SpooledEvent::from(&event(RowId::Batch, None));
    spooled.source = 0;
    assert!(spooled.into_event().is_err());
}
