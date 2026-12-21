use super::*;

fn deposit(sidecar: &CalvinApplySidecar, txn: TxnId, now: Instant) {
    sidecar.deposit_at(txn, now, |entry| {
        entry.or_default();
    });
}

/// A deposit no coordinator drains expires one TTL after it landed, on
/// the next deposit. A drained deposit is gone at once.
#[test]
fn undrained_deposits_expire_and_drained_ones_leave() {
    let sidecar = CalvinApplySidecar::new(Duration::from_secs(10));
    let start = Instant::now();
    let stale = TxnId::new(1, 0);
    let drained = TxnId::new(1, 1);
    deposit(&sidecar, stale, start);
    deposit(&sidecar, drained, start);
    assert!(sidecar.take(&drained).is_some());
    assert_eq!(sidecar.len(), 1);

    let fresh = TxnId::new(2, 0);
    deposit(&sidecar, fresh, start + Duration::from_secs(10));
    assert!(
        sidecar.take(&stale).is_none(),
        "the undrained deposit expired"
    );
    assert!(sidecar.take(&fresh).is_some(), "the fresh deposit stays");
    assert!(sidecar.is_empty());
}

/// A second participant's deposit into a held entry keeps the entry's
/// first deposit instant.
#[test]
fn a_coalesced_deposit_expires_with_its_first() {
    let sidecar = CalvinApplySidecar::new(Duration::from_secs(10));
    let start = Instant::now();
    let txn = TxnId::new(1, 0);
    deposit(&sidecar, txn, start);
    deposit(&sidecar, txn, start + Duration::from_secs(5));
    deposit(&sidecar, TxnId::new(2, 0), start + Duration::from_secs(10));
    assert!(sidecar.take(&txn).is_none());
}
