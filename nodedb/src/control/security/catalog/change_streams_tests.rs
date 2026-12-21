use crate::control::security::catalog::types::SystemCatalog;
use crate::event::cdc::stream_def::*;
use crate::types::DatabaseId;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn sample_stream(name: &str, collection: &str) -> ChangeStreamDef {
    ChangeStreamDef {
        database_id: DatabaseId::new(7),
        tenant_id: 1,
        name: name.into(),
        collection: collection.into(),
        op_filter: OpFilter::all(),
        format: StreamFormat::Json,
        retention: RetentionConfig::default(),
        compaction: CompactionConfig::default(),
        webhook: crate::event::webhook::WebhookConfig::default(),
        late_data: LateDataPolicy::default(),
        kafka: crate::event::kafka::KafkaDeliveryConfig::default(),
        owner: "admin".into(),
        created_at: 1000,
        subscriber_roles: Vec::new(),
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn put_get_roundtrip() {
    let cat = make_catalog();
    let def = sample_stream("orders_stream", "orders");
    cat.put_change_stream(&def).unwrap();

    let loaded = cat
        .get_change_stream(DatabaseId::new(7), 1, "orders_stream")
        .unwrap()
        .unwrap();
    assert_eq!(loaded.name, "orders_stream");
    assert_eq!(loaded.collection, "orders");
}

#[test]
fn delete_stream() {
    let cat = make_catalog();
    cat.put_change_stream(&sample_stream("s1", "c1")).unwrap();
    assert!(
        cat.delete_change_stream(DatabaseId::new(7), 1, "s1")
            .unwrap()
    );
    assert!(
        !cat.delete_change_stream(DatabaseId::new(7), 1, "s1")
            .unwrap()
    );
    assert!(
        cat.get_change_stream(DatabaseId::new(7), 1, "s1")
            .unwrap()
            .is_none()
    );
}

#[test]
fn load_all() {
    let cat = make_catalog();
    cat.put_change_stream(&sample_stream("s1", "orders"))
        .unwrap();
    cat.put_change_stream(&sample_stream("s2", "users"))
        .unwrap();

    let all = cat.load_all_change_streams().unwrap();
    assert_eq!(all.len(), 2);
}
