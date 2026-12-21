use super::*;

#[tokio::test]
async fn user_change_bus_produce_consume() {
    let (bus, mut rx) = UserChangeBus::new();
    bus.publish(UserChanged { user_id: 7 });
    let event = rx.recv().await.expect("should receive event");
    assert_eq!(event.user_id, 7);
}

#[tokio::test]
async fn multiple_events_ordered() {
    let (bus, mut rx) = UserChangeBus::new();
    for id in [1u64, 2, 3] {
        bus.publish(UserChanged { user_id: id });
    }
    for expected in [1u64, 2, 3] {
        let ev = rx.recv().await.expect("event present");
        assert_eq!(ev.user_id, expected);
    }
}
