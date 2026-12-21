use super::*;

fn tenant(n: u64) -> TenantId {
    TenantId::new(n)
}

fn database(n: u64) -> DatabaseId {
    DatabaseId::new(n)
}

#[tokio::test]
async fn basic_listen_notify() {
    let bus = NotifyBus::new(64);
    let t = tenant(1);
    let db = database(1);
    let (_, mut rx) = bus.listen(db, t, "orders");
    bus.notify(db, t, "orders", "hello");
    let n = rx.try_recv().unwrap();
    assert_eq!(n.channel, "orders");
    assert_eq!(n.payload, "hello");
}

#[tokio::test]
async fn unlisten_stops_delivery() {
    let bus = NotifyBus::new(64);
    let t = tenant(1);
    let db = database(1);
    let (sid, mut rx) = bus.listen(db, t, "orders");
    bus.notify(db, t, "orders", "first");
    assert!(rx.try_recv().is_ok());
    bus.unlisten(db, t, "orders", sid);
    bus.notify(db, t, "orders", "second");
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn tenant_isolation() {
    let bus = NotifyBus::new(64);
    let t1 = tenant(1);
    let t2 = tenant(2);
    let db = database(1);
    let (_, mut rx1) = bus.listen(db, t1, "ch");
    let (_, mut rx2) = bus.listen(db, t2, "ch");
    bus.notify(db, t1, "ch", "for-t1");
    // t1 receives; t2 does not.
    assert!(rx1.try_recv().is_ok());
    assert!(rx2.try_recv().is_err());
}

#[tokio::test]
async fn queue_full_increments_dropped() {
    let bus = NotifyBus::new(2); // tiny cap
    let t = tenant(1);
    let db = database(1);
    let (_, _rx) = bus.listen(db, t, "ch"); // don't drain
    bus.notify(db, t, "ch", "a");
    bus.notify(db, t, "ch", "b"); // fills the queue
    bus.notify(db, t, "ch", "c"); // should drop
    assert_eq!(bus.total_dropped(), 1);
}

#[tokio::test]
async fn unlisten_all() {
    let bus = NotifyBus::new(64);
    let t = tenant(1);
    let db = database(1);
    let (sid1, mut rx1) = bus.listen(db, t, "ch1");
    let (sid2, mut rx2) = bus.listen(db, t, "ch2");
    bus.unlisten_all(&[
        (db, t, "ch1".to_string(), sid1),
        (db, t, "ch2".to_string(), sid2),
    ]);
    bus.notify(db, t, "ch1", "msg");
    bus.notify(db, t, "ch2", "msg");
    assert!(rx1.try_recv().is_err());
    assert!(rx2.try_recv().is_err());
}

#[tokio::test]
async fn database_isolation() {
    let bus = NotifyBus::new(64);
    let tenant = tenant(1);
    let database_a = database(1);
    let database_b = database(2);
    let (_, mut receiver_a) = bus.listen(database_a, tenant, "orders");
    let (_, mut receiver_b) = bus.listen(database_b, tenant, "orders");

    bus.notify(database_a, tenant, "orders", "only-a");

    assert!(receiver_a.try_recv().is_ok());
    assert!(receiver_b.try_recv().is_err());
}

#[test]
fn channel_normalize() {
    assert_eq!(normalize_channel("Orders"), "orders");
    assert_eq!(normalize_channel("my_channel"), "my_channel");
}
