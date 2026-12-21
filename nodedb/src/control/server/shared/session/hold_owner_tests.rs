use super::super::conn_scope::{scoped, scoped_system_txn};
use super::*;

#[tokio::test]
async fn each_connection_gets_its_own_owner() {
    let first = scoped(async { current() }).await;
    let second = scoped(async { current() }).await;
    assert!(first.is_some());
    assert!(second.is_some());
    assert_ne!(first, second);
}

#[tokio::test]
async fn a_system_txn_keeps_the_connection_owner() {
    scoped(async {
        let outer = current();
        let inner = scoped_system_txn(async { current() }).await;
        assert_eq!(outer, inner);
    })
    .await;
}

#[tokio::test]
async fn no_owner_outside_a_connection() {
    assert_eq!(current(), None);
}
