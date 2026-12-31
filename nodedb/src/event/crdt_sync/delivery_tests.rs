use super::*;
use crate::event::crdt_sync::types::DeltaOp;

fn make_delta(collection: &str, lsn: u64) -> OutboundDelta {
    OutboundDelta {
        database_id: DatabaseId::new(7),
        collection: collection.into(),
        document_id: "doc-1".into(),
        payload: vec![1, 2, 3],
        prior_payload: None,
        audience: DeltaAudience::Subscribers,
        op: DeltaOp::Upsert,
        valid_interval: (i64::MIN, i64::MAX),
        lsn,
        record_lsn: Some(lsn),
        tenant_id: 1,
        peer_id: 42,
        sequence: lsn,
        crdt_bytes: Vec::new(),
    }
}

fn shape(collection: &str) -> SubscribedShape {
    SubscribedShape::new(collection.into(), Vec::new()).expect("empty predicate decodes")
}

fn register(
    delivery: &CrdtSyncDelivery,
    session_id: &str,
    database_id: DatabaseId,
    collections: &[&str],
    config: &DeliveryConfig,
) -> (mpsc::Receiver<OutboundDelta>, mpsc::Receiver<ControlFrame>) {
    let channels = delivery.register(session_id.into(), 42, 1, database_id, config);
    for collection in collections {
        assert_eq!(
            delivery.subscribe_shape(session_id, &format!("sh-{collection}"), shape(collection)),
            ShapeRegistration::Registered { replaced: None }
        );
    }
    channels
}

#[test]
fn register_and_unregister() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (_rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);
    assert_eq!(delivery.session_count(), 1);
    assert!(delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "users"));
    assert!(!delivery.has_subscribers(2, DatabaseId::new(7), "orders"));
    assert!(!delivery.has_subscribers(1, DatabaseId::new(8), "orders"));

    delivery.unregister("s1");
    assert_eq!(delivery.session_count(), 0);
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
}

/// A registration with no subscription receives nothing: empty means
/// deny, never "all collections".
#[tokio::test]
async fn empty_registration_receives_nothing() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (mut rx, mut crx) = register(&delivery, "s1", DatabaseId::new(7), &[], &config);
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));

    delivery.enqueue(make_delta("orders", 1));
    delivery.broadcast_collection_purged(
        1,
        DatabaseId::new(7),
        "orders",
        5,
        nodedb_types::Hlc::ZERO,
    );

    assert!(rx.try_recv().is_err());
    assert!(crx.try_recv().is_err());
}

#[tokio::test]
async fn enqueue_delivers_to_matching_session() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (mut rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);

    delivery.enqueue(make_delta("orders", 100));
    delivery.enqueue(make_delta("users", 200)); // Should NOT deliver.

    let delta = rx.try_recv().unwrap();
    assert_eq!(delta.collection, "orders");
    assert_eq!(delta.lsn, 100);

    // No more — "users" was filtered out.
    assert!(rx.try_recv().is_err());
}

#[test]
fn unsubscribe_releases_the_collection() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (mut rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);

    assert_eq!(
        delivery.unsubscribe_shape("s1", "sh-orders"),
        Some(shape("orders"))
    );
    assert!(delivery.unsubscribe_shape("s1", "sh-orders").is_none());
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));

    delivery.enqueue(make_delta("orders", 1));
    assert!(rx.try_recv().is_err());
}

#[test]
fn interest_counts_every_subscribed_session() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_a, _ac) = register(&delivery, "a", DatabaseId::new(7), &["orders"], &config);
    let (_b, _bc) = register(&delivery, "b", DatabaseId::new(7), &["orders"], &config);

    delivery.unregister("a");
    assert!(delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
    assert!(delivery.unsubscribe_shape("b", "sh-orders").is_some());
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
}

#[test]
fn restore_shape_undoes_a_failed_subscription() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);

    // A new shape under a fresh ID is released on restore.
    let ShapeRegistration::Registered { replaced } =
        delivery.subscribe_shape("s1", "sh-new", shape("users"))
    else {
        panic!("session is registered");
    };
    assert!(replaced.is_none());
    delivery.restore_shape("s1", "sh-new", replaced);
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "users"));

    // A shape that replaced an earlier one puts the earlier one back.
    let ShapeRegistration::Registered { replaced } =
        delivery.subscribe_shape("s1", "sh-orders", shape("users"))
    else {
        panic!("session is registered");
    };
    assert_eq!(replaced, Some(shape("orders")));
    delivery.restore_shape("s1", "sh-orders", replaced);
    assert!(delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "users"));
}

#[test]
fn subscription_to_an_unregistered_session_changes_nothing() {
    let delivery = CrdtSyncDelivery::new();
    assert_eq!(
        delivery.subscribe_shape("ghost", "sh1", shape("orders")),
        ShapeRegistration::SessionNotRegistered
    );
    assert!(!delivery.hold_collection("ghost", "orders"));
    assert!(delivery.subscriptions("ghost").is_none());
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
}

#[test]
fn reregistering_drops_the_earlier_subscriptions() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);
    let (_rx2, _crx2) = register(&delivery, "s1", DatabaseId::new(7), &[], &config);

    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
    assert_eq!(
        delivery.subscriptions("s1").map(|s| s.read().shape_count()),
        Some(0)
    );
}

#[test]
fn held_collection_hears_purges_but_no_rows() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (mut rx, mut crx) = register(&delivery, "s1", DatabaseId::new(7), &[], &config);
    assert!(delivery.hold_collection("s1", "orders"));

    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
    delivery.enqueue(make_delta("orders", 1));
    assert!(rx.try_recv().is_err());

    delivery.broadcast_collection_purged(
        1,
        DatabaseId::new(7),
        "orders",
        9,
        nodedb_types::Hlc::ZERO,
    );
    assert!(crx.try_recv().is_ok());
}

#[test]
fn purge_reaches_only_sessions_that_hold_the_collection() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_a, mut subscribed) = register(&delivery, "a", DatabaseId::new(7), &["orders"], &config);
    let (_b, mut other) = register(&delivery, "b", DatabaseId::new(7), &["users"], &config);

    delivery.broadcast_collection_purged(
        1,
        DatabaseId::new(7),
        "orders",
        9,
        nodedb_types::Hlc::ZERO,
    );

    assert!(subscribed.try_recv().is_ok());
    assert!(other.try_recv().is_err());
}

fn admin_notice() -> OutboundDelta {
    let mut notice = make_delta("_schedules", 0);
    notice.record_lsn = None;
    notice.audience = DeltaAudience::TenantAdmins;
    notice
}

#[tokio::test]
async fn delta_with_record_lsn_fans_out_to_all_subscribed_sessions() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (mut rx_a, _crx_a) = register(&delivery, "s-a", DatabaseId::new(7), &["orders"], &config);
    let (mut rx_b, _crx_b) = register(&delivery, "s-b", DatabaseId::new(7), &["orders"], &config);

    delivery.enqueue(make_delta("orders", 77));

    let da = rx_a.try_recv().expect("session A receives delta");
    let db = rx_b.try_recv().expect("session B receives delta");
    assert_eq!(da.record_lsn, Some(77));
    assert_eq!(db.record_lsn, Some(77));
}

#[test]
fn admin_notice_reaches_the_admin_queues_of_its_scope_only() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (mut same_rows, _sc) = register(&delivery, "same", DatabaseId::new(7), &[], &config);
    let mut same = delivery.register_admin_notices("same").expect("registered");
    let (_o, _oc) = register(&delivery, "other", DatabaseId::new(8), &[], &config);
    let mut other_db = delivery
        .register_admin_notices("other")
        .expect("registered");
    let (mut plain_rows, _pc) = register(&delivery, "plain", DatabaseId::new(7), &[], &config);

    delivery.enqueue(admin_notice());

    assert!(same.try_recv().is_ok());
    assert!(other_db.try_recv().is_err());
    assert!(
        same_rows.try_recv().is_err(),
        "a notice never enters the row queue"
    );
    assert!(
        plain_rows.try_recv().is_err(),
        "a session with no admin queue receives no notice"
    );
}

#[test]
fn full_admin_queue_marks_the_family() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_rows, _c) = register(&delivery, "admin", DatabaseId::new(7), &[], &config);
    let _notices = delivery
        .register_admin_notices("admin")
        .expect("registered");

    for _ in 0..=super::super::notices::ADMIN_NOTICE_QUEUE {
        delivery.enqueue(admin_notice());
    }

    assert_eq!(
        delivery.take_admin_resync("admin"),
        vec!["_schedules".to_string()]
    );
    assert!(delivery.take_resync("admin").is_empty());
}

#[test]
fn a_marked_collection_is_taken_again() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_rows, _c) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);

    delivery.mark_resync("s1", "orders");
    assert_eq!(delivery.take_resync("s1"), vec!["orders".to_string()]);
    assert!(delivery.take_resync("s1").is_empty());
}

#[tokio::test]
async fn backpressure_drops_the_newest_and_marks_resync() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig {
        max_queue_per_session: 2,
        ..Default::default()
    };

    let (mut rx, _crx) = register(
        &delivery,
        "s1",
        DatabaseId::new(7),
        &["a", "b", "c"],
        &config,
    );

    // Fill the channel (capacity 2).
    delivery.enqueue(make_delta("a", 1));
    delivery.enqueue(make_delta("b", 2));
    // The third is dropped (backpressure).
    delivery.enqueue(make_delta("c", 3));

    assert_eq!(
        delivery
            .deltas_dropped
            .load(std::sync::atomic::Ordering::Relaxed),
        1
    );
    // The queued deltas stay; the newest one is the one dropped.
    assert_eq!(
        rx.try_recv().map(|d| d.collection).ok().as_deref(),
        Some("a")
    );
    assert_eq!(
        rx.try_recv().map(|d| d.collection).ok().as_deref(),
        Some("b")
    );
    assert!(rx.try_recv().is_err());
    assert_eq!(delivery.take_resync("s1"), vec!["c".to_string()]);
    assert!(delivery.take_resync("s1").is_empty());
}

#[test]
fn same_tenant_other_database_does_not_receive_collection_purged() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (_source_delta_rx, mut source_control_rx) = register(
        &delivery,
        "source-database",
        DatabaseId::new(7),
        &["orders"],
        &config,
    );
    let (_other_delta_rx, mut other_control_rx) = register(
        &delivery,
        "other-database",
        DatabaseId::new(8),
        &["orders"],
        &config,
    );

    delivery.broadcast_collection_purged(
        1,
        DatabaseId::new(7),
        "orders",
        100,
        nodedb_types::Hlc::ZERO,
    );

    let control = source_control_rx
        .try_recv()
        .expect("source database is notified");
    assert_eq!(control.collection, "orders");
    assert_eq!(control.database_id, DatabaseId::new(7));
    let msg: nodedb_types::sync::wire::CollectionPurgedMsg =
        control.frame.decode_body().expect("purge frame decodes");
    assert_eq!(msg.database_id, DatabaseId::new(7));
    assert!(other_control_rx.try_recv().is_err());
}

#[test]
fn same_tenant_other_database_does_not_receive_delta() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();
    let (mut source_database_rx, _source_control_rx) = register(
        &delivery,
        "source-database",
        DatabaseId::new(7),
        &["orders"],
        &config,
    );
    let (mut other_database_rx, _other_control_rx) = register(
        &delivery,
        "other-database",
        DatabaseId::new(8),
        &["orders"],
        &config,
    );

    delivery.enqueue(make_delta("orders", 100));

    assert!(source_database_rx.try_recv().is_ok());
    assert!(other_database_rx.try_recv().is_err());
}

#[test]
fn prune_removes_closed_sessions() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (rx, _crx) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);
    assert_eq!(delivery.session_count(), 1);

    // Drop receiver → channel closed.
    drop(rx);
    delivery.prune_closed();
    assert_eq!(delivery.session_count(), 0);
    assert!(!delivery.has_subscribers(1, DatabaseId::new(7), "orders"));
}

#[test]
fn multiple_sessions_receive() {
    let delivery = CrdtSyncDelivery::new();
    let config = DeliveryConfig::default();

    let (mut rx1, _c1) = register(&delivery, "s1", DatabaseId::new(7), &["orders"], &config);
    let (mut rx2, _c2) = register(&delivery, "s2", DatabaseId::new(7), &["orders"], &config);

    delivery.enqueue(make_delta("orders", 100));

    assert!(rx1.try_recv().is_ok());
    assert!(rx2.try_recv().is_ok());
}
