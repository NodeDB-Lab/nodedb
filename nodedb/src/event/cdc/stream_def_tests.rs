use super::*;

#[test]
fn op_filter_matches() {
    let f = OpFilter {
        insert: true,
        update: false,
        delete: true,
    };
    assert!(f.matches("INSERT"));
    assert!(!f.matches("UPDATE"));
    assert!(f.matches("DELETE"));
}

#[test]
fn wildcard_matches_all() {
    let def = ChangeStreamDef {
        database_id: DatabaseId::new(7),
        tenant_id: 1,
        name: "all".into(),
        collection: "*".into(),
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
    };
    assert!(def.matches_collection("orders"));
    assert!(def.matches_collection("users"));
    assert!(def.is_wildcard());
}

#[test]
fn specific_collection_filter() {
    let def = ChangeStreamDef {
        database_id: DatabaseId::new(7),
        tenant_id: 1,
        name: "orders_stream".into(),
        collection: "orders".into(),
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
    };
    assert!(def.matches_collection("orders"));
    assert!(!def.matches_collection("users"));
    assert!(!def.is_wildcard());
}
