use super::*;

fn id(value: u64) -> ConnectionId {
    ConnectionId::new(value).unwrap_or_else(|_| unreachable!())
}

#[test]
fn same_peer_connections_have_independent_controls() {
    let registry = ConnectionRegistry::new();
    let first = id(1);
    let second = id(2);
    let first_rx = registry.register(first).unwrap_or_else(|_| unreachable!());
    let second_rx = registry.register(second).unwrap_or_else(|_| unreachable!());
    assert!(!*first_rx.borrow());
    assert!(!*second_rx.borrow());
    assert!(registry.request_cancel(first));
    assert!(*first_rx.borrow());
    assert!(!*second_rx.borrow());
}

#[test]
fn cancellation_is_sticky_for_existing_receivers() {
    let registry = ConnectionRegistry::new();
    let connection = id(1);
    let receiver = registry
        .register(connection)
        .unwrap_or_else(|_| unreachable!());
    assert!(registry.request_cancel(connection));
    assert!(*receiver.borrow());
    assert!(registry.request_cancel(connection));
    assert!(*receiver.borrow());
}

#[tokio::test]
async fn teardown_is_once_only_and_waiters_complete() {
    let registry = Arc::new(ConnectionRegistry::new());
    let connection = id(1);
    let _ = registry
        .register(connection)
        .unwrap_or_else(|_| unreachable!());
    let (control, first) = registry
        .begin_teardown(connection)
        .unwrap_or_else(|| unreachable!());
    assert!(first);
    let (_, second) = registry
        .begin_teardown(connection)
        .unwrap_or_else(|| unreachable!());
    assert!(!second);
    let waiter_control = Arc::clone(&control);
    let waiter = tokio::spawn(async move {
        ConnectionRegistry::wait_for_teardown(&waiter_control).await;
    });
    tokio::task::yield_now().await;
    registry.complete_teardown(connection, &control);
    let joined = waiter.await;
    assert!(joined.is_ok());
    assert!(!registry.contains(connection));
}
