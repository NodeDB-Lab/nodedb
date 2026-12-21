use super::*;

#[test]
fn homes_order_and_dedup() {
    assert_eq!(EdgeHomes::of(9, 3), EdgeHomes { low: 3, high: 9 });
    assert_eq!(EdgeHomes::of(9, 3).iter().collect::<Vec<_>>(), vec![3, 9]);
    assert_eq!(EdgeHomes::of(4, 4).iter().collect::<Vec<_>>(), vec![4]);
}

#[test]
fn changes_sum_per_collection_and_home_pair() {
    let mut delta = EdgeStorageDelta::default();
    let a = EdgeHomes::of(1, 2);
    let b = EdgeHomes::of(3, 3);
    delta.row((0, 1, "c"), a, 10, 5, true);
    delta.row((0, 1, "c"), a, 1, 1, true);
    delta.row((0, 1, "c"), b, 3, 0, true);
    delta.row((0, 1, "c"), b, 3, 0, false);
    assert_eq!(delta.entries[&(0, 1, a)]["c"], 17);
    assert_eq!(delta.entries[&(0, 1, b)]["c"], 0);
}
