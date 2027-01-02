use crate::event::types::deserialize_event_payload;

#[test]
fn deserialize_json_payload() {
    let json = serde_json::json!({"id": 1, "name": "test"});
    let bytes = serde_json::to_vec(&json).unwrap();
    let map = deserialize_event_payload(&bytes).unwrap();
    assert_eq!(map.get("id").unwrap(), &serde_json::json!(1));
    assert_eq!(map.get("name").unwrap(), &serde_json::json!("test"));
}

#[test]
fn deserialize_msgpack_payload() {
    let json = serde_json::json!({"status": "active", "count": 42});
    let bytes = nodedb_types::json_to_msgpack(&json).unwrap();
    let map = deserialize_event_payload(&bytes).unwrap();
    assert_eq!(map.get("status").unwrap(), &serde_json::json!("active"));
}

#[test]
fn deserialize_non_object_returns_none() {
    let bytes = serde_json::to_vec(&serde_json::json!([1, 2, 3])).unwrap();
    assert!(deserialize_event_payload(&bytes).is_none());
}

#[test]
fn a_shaped_kv_row_binds_its_key_and_value() {
    let row = nodedb_query::msgpack_scan::kv_row_msgpack("a", b"x").expect("row");
    let fields = super::row_fields(Some(&row), "a")
        .expect("a KV row decodes")
        .expect("an image is present");
    assert_eq!(
        fields.get("key"),
        Some(&nodedb_types::Value::String("a".into()))
    );
    assert_eq!(
        fields.get("value"),
        Some(&nodedb_types::Value::String("x".into()))
    );
}

#[test]
fn a_document_image_that_is_not_a_map_is_an_error() {
    assert!(super::row_fields(Some(b"x"), "a").is_err());
    assert!(super::row_fields(None, "a").expect("no image").is_none());
}

#[test]
fn row_fields_keeps_decimal_timestamp_and_uuid_types() {
    use std::collections::HashMap;

    use nodedb_types::{NdbDateTime, Value};

    let ts = NdbDateTime::parse("2024-01-01 02:00:00").expect("valid timestamp");
    let dec: rust_decimal::Decimal = "123456789012345678.95".parse().expect("valid decimal");
    let uuid = "550e8400-e29b-41d4-a716-446655440000".to_string();
    let row = HashMap::from([
        ("id".to_string(), Value::String("r1".into())),
        ("d".to_string(), Value::Decimal(dec)),
        ("ts".to_string(), Value::NaiveDateTime(ts)),
        ("u".to_string(), Value::Uuid(uuid.clone())),
    ]);
    let body = nodedb_types::value_to_document_body(&Value::Object(row)).expect("encode body");
    let fields = super::row_fields(Some(&body), "r1")
        .expect("decode typed event payload")
        .expect("row fields");
    assert_eq!(fields.get("d"), Some(&Value::Decimal(dec)));
    assert_eq!(fields.get("ts"), Some(&Value::NaiveDateTime(ts)));
    assert_eq!(fields.get("u"), Some(&Value::Uuid(uuid)));
}

#[tokio::test]
async fn deferred_source_fires_async_and_deferred_modes_without_sync() {
    use crate::control::security::catalog::trigger_types::{
        StoredTrigger, TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity,
        TriggerSecurity, TriggerTiming,
    };
    use crate::event::action::{ActionId, ActionRetryQueue};
    use crate::event::types::EventSource;
    use crate::types::DatabaseId;

    let dir = tempfile::tempdir().expect("create trigger test dir");
    let (_wal, _watermarks, state, _dlq, _cdc) = crate::event::test_utils::event_test_deps(&dir);
    let mk = |name: &str, mode: TriggerExecutionMode| StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: format!("BEGIN RAISE EXCEPTION '{name}'; END"),
        priority: 0,
        enabled: true,
        execution_mode: mode,
        security: TriggerSecurity::Definer,
        batch_mode: TriggerBatchMode::default(),
        owner: "nodedb".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    state
        .trigger_registry
        .register(mk("t_sync", TriggerExecutionMode::Sync));
    state
        .trigger_registry
        .register(mk("t_async", TriggerExecutionMode::Async));
    state
        .trigger_registry
        .register(mk("t_deferred", TriggerExecutionMode::Deferred));

    let mut event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
    event.source = EventSource::Deferred;

    let mut queue = ActionRetryQueue::in_memory();
    super::dispatch_event_triggers(&event, &state, &mut queue, false).await;
    let fired: Vec<String> = queue
        .take_all()
        .into_iter()
        .filter_map(|item| match item.key.action {
            ActionId::TriggerRow { trigger_name } => Some(trigger_name),
            _ => None,
        })
        .collect();
    assert_eq!(
        fired,
        vec!["t_async".to_string(), "t_deferred".to_string()],
        "Deferred events must fire both Async and Deferred triggers once, never Sync"
    );
}
