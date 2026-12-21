use super::*;

fn totals(rows: &[(u64, u64, u64)]) -> TenantTotals {
    rows.iter()
        .map(|(d, t, b)| ((DatabaseId::new(*d), TenantId::new(*t)), *b))
        .collect()
}

#[test]
fn reads_are_zero_and_incomplete_before_the_first_round() {
    let store = ClusterStorageTotals::default();
    assert!(!store.has_total());
    assert_eq!(store.bytes(DatabaseId::new(1), TenantId::new(1)), 0);
    assert_eq!(store.database_bytes(DatabaseId::new(1)), 0);
    assert_eq!(store.tenant_bytes(TenantId::new(1)), 0);
}

#[test]
fn a_round_publishes_totals_and_roll_ups() {
    let store = ClusterStorageTotals::default();
    store.publish(totals(&[(1, 1, 10), (1, 2, 5), (2, 1, 3)]), false);
    assert!(!store.has_total(), "an incomplete round sets no total");
    assert_eq!(store.bytes(DatabaseId::new(1), TenantId::new(2)), 5);
    assert_eq!(store.database_bytes(DatabaseId::new(1)), 15);
    assert_eq!(store.tenant_bytes(TenantId::new(1)), 13);

    let prior = store.publish(totals(&[(1, 1, 4)]), true);
    assert!(store.has_total());
    assert_eq!(prior.by_database[&DatabaseId::new(2)], 3);
    assert_eq!(store.database_bytes(DatabaseId::new(2)), 0);

    store.publish(totals(&[]), false);
    assert!(store.has_total(), "a later incomplete round keeps the flag");
}
