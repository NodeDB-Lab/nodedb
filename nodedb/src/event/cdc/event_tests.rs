use super::*;

#[test]
fn cdc_event_json_roundtrip() {
    let event = CdcEvent {
        sequence: 1,
        partition: 42,
        collection: "orders".into(),
        op: "INSERT".into(),
        row_id: "order-1".into(),
        event_time: 1700000000000,
        lsn: 100,
        index: 100,
        epoch: 0,
        tenant_id: 1,
        source: crate::event::EventSource::User,
        database_id: DatabaseId::DEFAULT,
        new_value: Some(serde_json::json!({"id": 1, "total": 99.99})),
        old_value: None,
        schema_version: 0,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
    };

    let bytes = event.to_json_bytes();
    let parsed: CdcEvent = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(parsed.collection, "orders");
    assert_eq!(parsed.sequence, 1);
    assert_eq!(event.offset_token(), "0:100:1");
    let json: serde_json::Value = sonic_rs::from_slice(&bytes).unwrap();
    assert_eq!(json["offset"], "0:100:1");
    assert!(parsed.old_value.is_none());
}

#[test]
fn remote_payload_preserves_composite_position() {
    let event = CdcEvent {
        sequence: 2,
        partition: 10,
        collection: "users".into(),
        op: "UPDATE".into(),
        row_id: "user-5".into(),
        event_time: 1700000001000,
        lsn: 200,
        index: 200,
        epoch: 4,
        tenant_id: 1,
        source: crate::event::EventSource::User,
        database_id: DatabaseId::DEFAULT,
        new_value: Some(serde_json::json!({"name": "Alice"})),
        old_value: Some(serde_json::json!({"name": "Bob"})),
        schema_version: 0,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
    };

    let bytes = event.to_msgpack_bytes();
    let parsed: CdcEvent = zerompk::from_msgpack(&bytes).unwrap();
    assert_eq!(parsed.op, "UPDATE");
    assert_eq!(
        parsed.position(),
        super::super::offset::CdcOffset::at(4, 200, 2)
    );
    assert!(parsed.old_value.is_some());
}

#[test]
fn cdc_event_bitemporal_stamps_roundtrip() {
    let event = CdcEvent {
        sequence: 3,
        partition: 0,
        collection: "users".into(),
        op: "INSERT".into(),
        row_id: "u-1".into(),
        event_time: 1700000002000,
        lsn: 300,
        index: 300,
        epoch: 0,
        tenant_id: 1,
        source: crate::event::EventSource::User,
        database_id: DatabaseId::DEFAULT,
        new_value: Some(serde_json::json!({"name": "Carol"})),
        old_value: None,
        schema_version: 0,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        field_diffs: None,
        system_time_ms: Some(1_700_000_000_000),
        valid_time_ms: Some(1_500_000_000_000),
    };

    let json = event.to_json_bytes();
    let parsed_json: CdcEvent = serde_json::from_slice(&json).unwrap();
    assert_eq!(parsed_json.system_time_ms, Some(1_700_000_000_000));
    assert_eq!(parsed_json.valid_time_ms, Some(1_500_000_000_000));

    let mp = event.to_msgpack_bytes();
    let parsed_mp: CdcEvent = zerompk::from_msgpack(&mp).unwrap();
    assert_eq!(parsed_mp.system_time_ms, Some(1_700_000_000_000));
    assert_eq!(parsed_mp.valid_time_ms, Some(1_500_000_000_000));
}

#[test]
fn a_restored_row_is_tagged_restore_in_json_and_msgpack() {
    let event = CdcEvent {
        sequence: 4,
        partition: 0,
        collection: "users".into(),
        op: "INSERT".into(),
        row_id: "u-2".into(),
        event_time: 1700000003000,
        lsn: 400,
        index: 400,
        epoch: 0,
        tenant_id: 1,
        source: crate::event::EventSource::Restore,
        database_id: DatabaseId::DEFAULT,
        new_value: Some(serde_json::json!({"name": "Dana"})),
        old_value: None,
        schema_version: 0,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
    };

    let json: serde_json::Value = sonic_rs::from_slice(&event.to_json_bytes()).unwrap();
    assert_eq!(json["source"], "restore");
    let parsed_json: CdcEvent = serde_json::from_slice(&event.to_json_bytes()).unwrap();
    assert_eq!(parsed_json.source, crate::event::EventSource::Restore);

    let parsed_mp: CdcEvent = zerompk::from_msgpack(&event.to_msgpack_bytes()).unwrap();
    assert_eq!(parsed_mp.source, crate::event::EventSource::Restore);
}

/// An event without `database_id` fails to decode in MessagePack and JSON.
#[test]
fn an_event_missing_database_id_is_refused() {
    let event = CdcEvent {
        sequence: 5,
        partition: 0,
        collection: "users".into(),
        op: "INSERT".into(),
        row_id: "u-3".into(),
        event_time: 1700000004000,
        lsn: 500,
        index: 500,
        epoch: 0,
        tenant_id: 1,
        source: crate::event::EventSource::User,
        database_id: DatabaseId::DEFAULT,
        new_value: None,
        old_value: None,
        schema_version: 0,
        new_value_mp: CachedMsgpack::default(),
        old_value_mp: CachedMsgpack::default(),
        field_diffs: None,
        system_time_ms: None,
        valid_time_ms: None,
    };

    let mp = event.to_msgpack_bytes();
    let value: zerompk::Value<'_> = zerompk::from_msgpack(&mp).unwrap();
    let zerompk::Value::Map(entries) = value else {
        panic!("event must encode as a map");
    };
    let entries: Vec<_> = entries
        .into_iter()
        .filter(|(k, _)| !matches!(k, zerompk::Value::String(name) if &**name == "database_id"))
        .collect();
    let stripped = zerompk::to_msgpack_vec(&zerompk::Value::Map(entries)).unwrap();
    assert!(zerompk::from_msgpack::<CdcEvent>(&stripped).is_err());

    let mut json: serde_json::Value = sonic_rs::from_slice(&event.to_json_bytes()).unwrap();
    if let Some(object) = json.as_object_mut() {
        object.remove("database_id");
    }
    let stripped_json = sonic_rs::to_vec(&json).unwrap();
    assert!(serde_json::from_slice::<CdcEvent>(&stripped_json).is_err());
}
