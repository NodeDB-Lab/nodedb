use super::*;

#[test]
fn changes_sum_per_collection_and_per_tenant() {
    let mut delta = StorageDelta::default();
    delta.stored(1, 2, "a", 10, 5);
    delta.stored(1, 2, "a", 1, 1);
    delta.removed(1, 2, "b", 3, 0);
    delta.stored(1, 3, "a", 4, 0);
    assert_eq!(delta.entries.len(), 3);
    assert_eq!(delta.entries[0].3, 17);
    let mut sums = delta.tenant_sums();
    sums.sort_unstable();
    assert_eq!(sums, vec![(1, 2, 14), (1, 3, 4)]);
}

#[test]
fn an_overwrite_counts_the_value_difference() {
    let mut delta = StorageDelta::default();
    delta.replaced(0, 0, "c", 8, Some(10), 4);
    assert_eq!(delta.entries[0].3, -6);
    let mut fresh = StorageDelta::default();
    fresh.replaced(0, 0, "c", 8, None, 4);
    assert_eq!(fresh.entries[0].3, 12);
}

#[test]
fn a_cancelled_change_is_empty() {
    let mut delta = StorageDelta::default();
    delta.stored(0, 0, "c", 2, 2);
    delta.removed(0, 0, "c", 2, 2);
    assert!(delta.is_empty());
}
