use super::*;
use crate::event::cdc::stream_def::*;
use crate::types::DatabaseId;

fn sample_def(name: &str, collection: &str) -> ChangeStreamDef {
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
        created_at: 0,
        subscriber_roles: Vec::new(),
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn register_and_lookup() {
    let reg = StreamRegistry::new();
    reg.register(sample_def("orders_stream", "orders"));

    assert!(reg.get(DatabaseId::new(7), 1, "orders_stream").is_some());
    assert!(reg.get(DatabaseId::new(7), 1, "nonexistent").is_none());
    assert!(reg.get(DatabaseId::new(7), 2, "orders_stream").is_none());
}

#[test]
fn find_matching_collection() {
    let reg = StreamRegistry::new();
    reg.register(sample_def("s1", "orders"));
    reg.register(sample_def("s2", "orders"));
    reg.register(sample_def("s3", "users"));

    let matches = reg.find_matching(DatabaseId::new(7), 1, "orders");
    assert_eq!(matches.len(), 2);

    let matches = reg.find_matching(DatabaseId::new(7), 1, "users");
    assert_eq!(matches.len(), 1);
}

#[test]
fn wildcard_matches_everything() {
    let reg = StreamRegistry::new();
    reg.register(sample_def("all", "*"));

    assert_eq!(reg.find_matching(DatabaseId::new(7), 1, "orders").len(), 1);
    assert_eq!(reg.find_matching(DatabaseId::new(7), 1, "users").len(), 1);
    assert_eq!(
        reg.find_matching(DatabaseId::new(7), 1, "anything").len(),
        1
    );
}

#[test]
fn unregister() {
    let reg = StreamRegistry::new();
    reg.register(sample_def("s1", "orders"));
    assert!(reg.unregister(DatabaseId::new(7), 1, "s1"));
    assert!(!reg.unregister(DatabaseId::new(7), 1, "s1"));
    assert!(reg.is_empty());
}

#[test]
fn registered_streams_publish_their_collections() {
    let reg = StreamRegistry::new();
    let interest = reg.interest();
    reg.register(sample_def("s1", "orders"));
    // Callers ask with the storage name: qualified outside the default
    // database.
    assert!(interest.contains(DatabaseId::new(7), "7/orders"));
    assert!(!interest.contains(DatabaseId::new(7), "7/users"));
    assert!(!interest.contains(DatabaseId::DEFAULT, "orders"));

    reg.register(sample_def("all", "*"));
    assert!(interest.contains(DatabaseId::new(7), "7/users"));

    reg.unregister(DatabaseId::new(7), 1, "all");
    reg.unregister(DatabaseId::new(7), 1, "s1");
    assert!(!interest.contains(DatabaseId::new(7), "7/orders"));
}
