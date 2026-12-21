use super::*;
use crate::event::cdc::stream_def::RetentionConfig;

fn definition(database_id: DatabaseId, tenant_id: u64, name: &str) -> TopicDef {
    TopicDef {
        database_id,
        tenant_id,
        name: name.into(),
        retention: RetentionConfig::default(),
        owner: "test".into(),
        created_at: 0,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[tokio::test]
async fn live_buses_are_isolated_by_topic_and_scope() {
    let registry = EpTopicRegistry::new();
    let database_id = DatabaseId::new(7);
    registry.register(definition(database_id, 1, "events"));
    registry.register(definition(database_id, 1, "other"));
    registry.register(definition(database_id, 2, "events"));
    let mut exact = registry
        .subscribe(database_id, 1, "events")
        .expect("receiver");
    let mut scope = registry.subscribe_scope(database_id, 1);
    let message = Arc::new(TopicMessage {
        database_id,
        tenant_id: 1,
        topic: "other".into(),
        sequence: 1,
        event_time: 1,
        lsn: 1,
        epoch: 0,
        payload: "{}".into(),
    });
    registry.broadcast_committed(Arc::clone(&message));
    assert!(matches!(
        exact.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    assert!(Arc::ptr_eq(
        &scope.recv().await.expect("scoped message"),
        &message
    ));
    assert_eq!(registry.topic_receiver_count(database_id, 2, "events"), 0);
}

#[tokio::test]
async fn lifecycle_lock_survives_unregister() {
    let registry = EpTopicRegistry::new();
    let database_id = DatabaseId::new(7);
    registry.register(definition(database_id, 1, "events"));
    let lock = registry.lifecycle_lock(database_id, 1, "events");
    assert!(registry.unregister(database_id, 1, "events"));
    assert!(Arc::ptr_eq(
        &lock,
        &registry.lifecycle_lock(database_id, 1, "events")
    ));
}
