use super::*;

#[test]
fn a_held_event_round_trips_its_row_and_op() {
    let event = WriteEvent {
        sequence: 9,
        collection: Arc::from("orders"),
        op: WriteOp::Update,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("o-1")),
        lsn: Lsn::new(40),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(7),
        source: EventSource::User,
        new_value: Some(Arc::from(&[1u8, 2][..])),
        old_value: Some(Arc::from(&[3u8][..])),
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(5),
        image_fault: None,
        crdt_bytes: Vec::new(),
    };
    let held = HeldAction::of(&event).expect("a row write is held");
    let back = HeldAction::from_bytes(&held.to_bytes().expect("encode")).expect("decode");
    assert_eq!(back, held);
    let fired = back
        .to_event(CdcOffset::data_event(0, 12, 1))
        .expect("rebuild");
    assert_eq!(fired.op, WriteOp::Update);
    assert_eq!(fired.row_id.as_str(), "o-1");
    assert_eq!(fired.vshard_id, VShardId::new(7));
    assert_eq!(fired.lsn, Lsn::new(12));
    assert_eq!(fired.new_value.as_deref(), Some(&[1u8, 2][..]));
}

#[test]
fn an_edge_or_heartbeat_is_not_held() {
    let mut event = WriteEvent {
        sequence: 1,
        collection: Arc::from("orders"),
        op: WriteOp::Heartbeat,
        row_id: RowId::Heartbeat,
        lsn: Lsn::new(1),
        record: None,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: None,
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: None,
        image_fault: None,
        crdt_bytes: Vec::new(),
    };
    assert!(HeldAction::of(&event).is_none());
    event.op = WriteOp::Insert;
    assert!(HeldAction::of(&event).is_none());
}
