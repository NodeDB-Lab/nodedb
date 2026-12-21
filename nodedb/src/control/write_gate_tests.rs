use std::time::Duration;

use super::*;

/// An exclusive hold on one incarnation never blocks another
/// incarnation's writes, and it blocks its own.
#[tokio::test]
async fn a_gate_blocks_only_its_own_incarnation() {
    let rekeyed = GateKey::Array(Hlc::new(9_001, 0));
    let other = GateKey::Array(Hlc::new(9_002, 0));
    let rekey = exclusive(rekeyed.clone()).await;

    let unrelated = tokio::time::timeout(Duration::from_millis(200), shared(other)).await;
    assert!(unrelated.is_ok(), "another incarnation's write proceeds");

    let blocked = tokio::time::timeout(Duration::from_millis(50), shared(rekeyed.clone())).await;
    assert!(blocked.is_err(), "the rekeyed incarnation's write waits");

    drop(rekey);
    let after = tokio::time::timeout(Duration::from_millis(200), shared(rekeyed)).await;
    assert!(after.is_ok(), "the write proceeds after the rekey");
}

#[tokio::test]
async fn a_released_gate_is_forgotten() {
    let key = GateKey::Collection {
        database_id: 0,
        tenant_id: 1,
        name: "orders".into(),
    };
    let first = shared(key.clone()).await;
    let second = shared(key.clone()).await;
    drop(first);
    assert!(held(&key), "still held by the second write");
    drop(second);
    assert!(!held(&key));
}
