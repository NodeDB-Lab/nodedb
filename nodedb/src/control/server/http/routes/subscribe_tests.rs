use super::*;
use crate::control::change_stream::ChangeOperation;
use crate::types::Lsn;

#[test]
fn subscription_lifecycle() {
    let mgr = SubscriptionManager::new();
    let id1 = mgr.register();
    let id2 = mgr.register();
    assert_eq!(mgr.active_count(), 2);
    assert_ne!(id1, id2);

    mgr.unregister(id1);
    assert_eq!(mgr.active_count(), 1);

    mgr.record_delivery();
    mgr.record_delivery();
    mgr.record_drop();
    assert_eq!(mgr.events_delivered(), 2);
    assert_eq!(mgr.events_dropped(), 1);
}

#[test]
fn filter_matching() {
    let event = ChangeEvent {
        lsn: Lsn::new(1),
        tenant_id: TenantId::new(1),
        collection: "orders".into(),
        document_id: nodedb_types::RowIdentity::from_user_key("o1"),
        operation: ChangeOperation::Insert,
        timestamp_ms: 0,
        after: None,
    };

    assert!(matches_filter(&event, "orders", TenantId::new(1), None));
    assert!(!matches_filter(&event, "users", TenantId::new(1), None));
    assert!(!matches_filter(&event, "orders", TenantId::new(99), None));
}

#[test]
fn notification_from_event() {
    let event = ChangeEvent {
        lsn: Lsn::new(42),
        tenant_id: TenantId::new(1),
        collection: "orders".into(),
        document_id: nodedb_types::RowIdentity::from_user_key("o1"),
        operation: ChangeOperation::Update,
        timestamp_ms: 12345,
        after: None,
    };
    let notif = ChangeNotification::from(&event);
    assert_eq!(notif.event, "UPDATE");
    assert_eq!(notif.doc_id, "o1");
    assert_eq!(notif.lsn, 42);
}
