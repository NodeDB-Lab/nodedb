use super::*;
use crate::control::change_stream::{ChangeEvent, ChangeOperation, ChangeStream};
use crate::types::{DatabaseId, Lsn, TenantId};
use nodedb_types::RowIdentity;

#[test]
fn live_subscription_store_and_check() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5001".parse().unwrap();
    store.ensure_session(addr);

    assert!(!store.has_live_subscriptions(addr));

    let stream = ChangeStream::new(64);
    let sub = stream.subscribe(Some("orders".into()), None);
    store.add_live_subscription(addr, "live_orders".into(), sub);

    assert!(store.has_live_subscriptions(addr));
}

#[test]
fn live_subscription_drain_empty() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5002".parse().unwrap();
    store.ensure_session(addr);

    let stream = ChangeStream::new(64);
    let sub = stream.subscribe(Some("orders".into()), None);
    store.add_live_subscription(addr, "live_orders".into(), sub);

    // No events published — drain returns empty.
    let notifications = store.drain_live_notifications(addr);
    assert!(notifications.is_empty());
}

#[test]
fn live_subscription_drain_receives_events() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5003".parse().unwrap();
    store.ensure_session(addr);

    let stream = ChangeStream::new(64);
    let sub = stream.subscribe(Some("orders".into()), None);
    store.add_live_subscription(addr, "live_orders".into(), sub);

    // Publish a matching event.
    stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key("o42"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 0,
            after: None,
        }],
    );

    let notifications = store.drain_live_notifications(addr);
    assert_eq!(notifications.len(), 1);
    assert_eq!(notifications[0].0, "live_orders");
    // The payload keeps the `OPERATION:document_id` prefix and appends an
    // opaque `;cursor=<token>` suffix clients persist as a delivery position.
    // The token itself is not asserted here — it is covered where it is built.
    assert!(
        notifications[0].1.starts_with("INSERT:o42;cursor="),
        "unexpected live payload: {}",
        notifications[0].1
    );
}

#[test]
fn live_subscription_filters_by_collection() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5004".parse().unwrap();
    store.ensure_session(addr);

    let stream = ChangeStream::new(64);
    let sub = stream.subscribe(Some("orders".into()), None);
    store.add_live_subscription(addr, "live_orders".into(), sub);

    // Publish event for a different collection — must be filtered out.
    stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "users".into(),
            document_id: RowIdentity::from_user_key("u1"),
            operation: ChangeOperation::Update,
            timestamp_ms: 0,
            after: None,
        }],
    );

    let notifications = store.drain_live_notifications(addr);
    assert!(notifications.is_empty());
}

#[test]
fn live_subscription_no_session_returns_empty() {
    let store = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5005".parse().unwrap();
    // No session created — must return empty, not panic.
    let notifications = store.drain_live_notifications(addr);
    assert!(notifications.is_empty());
    assert!(!store.has_live_subscriptions(addr));
}

#[test]
fn drain_live_notifications_isolates_selected_database() {
    let sessions = SessionStore::new();
    let stream = ChangeStream::new(8);
    let address: std::net::SocketAddr =
        "127.0.0.1:5007".parse().expect("valid test socket address");
    let session = SessionId::from(address);
    sessions.ensure_session(address);
    let selected_database = DatabaseId::new(9);
    let subscription = stream.subscribe_in_database(
        Some("orders".into()),
        Some(TenantId::new(1)),
        selected_database,
    );
    sessions.add_live_subscription(session, "live_orders".into(), subscription);

    for (index, database_id, lsn, document_id) in [
        (1, DatabaseId::DEFAULT, Lsn::new(1), "default-order"),
        (2, selected_database, Lsn::new(2), "selected-order"),
    ] {
        stream.settle_entry(
            1,
            index,
            database_id,
            vec![ChangeEvent {
                lsn,
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
                document_id: RowIdentity::from_user_key(document_id),
                operation: ChangeOperation::Insert,
                timestamp_ms: 1,
                after: None,
            }],
        );
    }

    assert_eq!(
        sessions.drain_live_notifications(session),
        vec![(
            "live_orders".into(),
            "INSERT:selected-order;cursor=".to_owned()
                + &stream
                    .query_changes_in_database(
                        TenantId::new(1),
                        selected_database,
                        Some("orders"),
                        crate::control::change_stream::ReplayStart::Timestamp(0),
                        1,
                    )
                    .expect("selected event cursor")
                    .events[0]
                    .cursor
                    .to_string(),
        )]
    );
}

#[test]
fn lagged_subscription_resets_and_is_removed() {
    let sessions = SessionStore::new();
    let stream = ChangeStream::new(1);
    let address: std::net::SocketAddr =
        "127.0.0.1:5009".parse().expect("valid test socket address");
    let session = SessionId::from(address);
    sessions.ensure_session(address);
    sessions.add_live_subscription(
        session,
        "live_orders".into(),
        stream.subscribe(Some("orders".into()), Some(TenantId::new(1))),
    );

    for (index, lsn, document_id) in [
        (1, Lsn::new(1), "dropped-order"),
        (2, Lsn::new(2), "gap-order"),
    ] {
        stream.settle_entry(
            1,
            index,
            DatabaseId::DEFAULT,
            vec![ChangeEvent {
                lsn,
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
                document_id: RowIdentity::from_user_key(document_id),
                operation: ChangeOperation::Insert,
                timestamp_ms: 1,
                after: None,
            }],
        );
    }

    assert_eq!(
        sessions.drain_live_notifications(session),
        vec![("live_orders".into(), "RESET_REQUIRED:lagged:1".into())]
    );
    assert!(!sessions.has_live_subscriptions(session));
    assert_eq!(stream.subscriber_count(), 0);

    stream.settle_entry(
        1,
        3,
        DatabaseId::DEFAULT,
        vec![ChangeEvent {
            lsn: Lsn::new(3),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key("later-order"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        }],
    );
    assert!(sessions.drain_live_notifications(session).is_empty());
}

#[test]
fn lagged_subscription_does_not_remove_healthy_sibling() {
    let sessions = SessionStore::new();
    let lagged_stream = ChangeStream::new(1);
    let healthy_stream = ChangeStream::new(8);
    let address: std::net::SocketAddr =
        "127.0.0.1:5010".parse().expect("valid test socket address");
    let session = SessionId::from(address);
    sessions.ensure_session(address);
    sessions.add_live_subscription(
        session,
        "lagged".into(),
        lagged_stream.subscribe(Some("orders".into()), Some(TenantId::new(1))),
    );
    sessions.add_live_subscription(
        session,
        "healthy".into(),
        healthy_stream.subscribe(Some("orders".into()), Some(TenantId::new(1))),
    );

    for index in [1, 2] {
        lagged_stream.settle_entry(
            1,
            index,
            DatabaseId::DEFAULT,
            vec![ChangeEvent {
                lsn: Lsn::new(index),
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
                document_id: RowIdentity::from_user_key("lagged-order"),
                operation: ChangeOperation::Insert,
                timestamp_ms: 1,
                after: None,
            }],
        );
    }
    healthy_stream.settle_entry(
        1,
        1,
        DatabaseId::DEFAULT,
        vec![ChangeEvent {
            lsn: Lsn::new(3),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key("healthy-order"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        }],
    );

    assert_eq!(
        sessions.drain_live_notifications(session),
        vec![
            ("lagged".into(), "RESET_REQUIRED:lagged:1".into()),
            (
                "healthy".into(),
                "INSERT:healthy-order;cursor=".to_owned()
                    + &healthy_stream
                        .query_changes(
                            TenantId::new(1),
                            None,
                            crate::control::change_stream::ReplayStart::Timestamp(0),
                            1,
                        )
                        .expect("healthy event cursor")
                        .events[0]
                        .cursor
                        .to_string(),
            ),
        ]
    );
    assert!(sessions.has_live_subscriptions(session));
    assert_eq!(lagged_stream.subscriber_count(), 0);
    assert_eq!(healthy_stream.subscriber_count(), 1);
}

#[test]
fn filtered_position_gaps_are_accepted_but_a_feed_gap_resets() {
    use crate::control::change_stream::ChangePartition;
    use crate::event::cdc::CdcOffset;

    let stream = ChangeStream::new(8);
    let subscription = stream.subscribe(Some("orders".into()), Some(TenantId::new(1)));
    let mut live = LiveSubscription::new("live_orders".into(), subscription);
    let event = |index, floor| {
        SequencedChangeEvent::new(
            ChangePartition(2),
            CdcOffset::data_event(0, index, 1),
            floor,
            DatabaseId::DEFAULT,
            ChangeEvent {
                lsn: Lsn::new(1),
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
                document_id: RowIdentity::from_user_key("order"),
                operation: ChangeOperation::Insert,
                timestamp_ms: 1,
                after: None,
            },
        )
    };
    assert!(matches!(
        live.accept(event(7, CdcOffset::ZERO)),
        LiveCursorResult::Deliver(_)
    ));
    assert!(matches!(
        live.accept(event(9, CdcOffset::ZERO)),
        LiveCursorResult::Deliver(_)
    ));
    assert!(matches!(
        live.accept(event(9, CdcOffset::ZERO)),
        LiveCursorResult::Skip
    ));
    assert!(matches!(
        live.accept(event(20, CdcOffset::whole_index(15))),
        LiveCursorResult::Reset
    ));
}

#[test]
fn database_switch_drops_live_subscriptions_from_previous_database() {
    let sessions = SessionStore::new();
    let stream = ChangeStream::new(8);
    let address: std::net::SocketAddr =
        "127.0.0.1:5008".parse().expect("valid test socket address");
    let session = SessionId::from(address);
    sessions.ensure_session(address);
    let database_a = DatabaseId::new(8);
    let database_b = DatabaseId::new(9);
    let subscription =
        stream.subscribe_in_database(Some("orders".into()), Some(TenantId::new(1)), database_a);
    sessions.add_live_subscription(session, "live_orders".into(), subscription);
    assert_eq!(stream.subscriber_count(), 1);

    sessions.reset_for_database_switch(session, database_b);
    stream.settle_entry(
        1,
        1,
        database_a,
        vec![ChangeEvent {
            lsn: Lsn::new(3),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key("old-database-order"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        }],
    );

    assert_eq!(stream.subscriber_count(), 0);
    assert!(sessions.drain_live_notifications(session).is_empty());
}

#[test]
fn cancel_live_subscription_removes_only_matching_id() {
    let sessions = SessionStore::new();
    let stream = ChangeStream::new(8);
    let address: std::net::SocketAddr =
        "127.0.0.1:5009".parse().expect("valid test socket address");
    let session = SessionId::from(address);
    sessions.ensure_session(address);
    let db = DatabaseId::DEFAULT;

    let sub1 = stream.subscribe_in_database(Some("orders".into()), Some(TenantId::new(1)), db);
    let id1 = sub1.id;
    let sub2 = stream.subscribe_in_database(Some("orders".into()), Some(TenantId::new(1)), db);
    let id2 = sub2.id;
    assert_ne!(id1, id2);

    sessions.add_live_subscription(session, "live_orders_1".into(), sub1);
    sessions.add_live_subscription(session, "live_orders_2".into(), sub2);
    assert_eq!(stream.subscriber_count(), 2);

    assert!(sessions.cancel_live_subscription(session, id1));
    assert!(!sessions.cancel_live_subscription(session, id1));
    assert!(!sessions.cancel_live_subscription(session, 999_999));
    assert_eq!(stream.subscriber_count(), 1);

    stream.settle_entry(
        1,
        1,
        db,
        vec![ChangeEvent {
            lsn: Lsn::new(1),
            tenant_id: TenantId::new(1),
            collection: "orders".into(),
            document_id: RowIdentity::from_user_key("o1"),
            operation: ChangeOperation::Insert,
            timestamp_ms: 1,
            after: None,
        }],
    );

    let drained = sessions.drain_live_notifications(session);
    assert_eq!(drained.len(), 1);
    assert_eq!(drained[0].0, "live_orders_2");
}
