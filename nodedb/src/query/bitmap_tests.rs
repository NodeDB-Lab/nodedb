use super::*;

#[test]
fn create_and_check() {
    let bm = from_ids(vec![1, 5, 10, 100]);
    assert!(bm.contains(1));
    assert!(bm.contains(10));
    assert!(!bm.contains(2));
    assert_eq!(bm.len(), 4);
}

#[test]
fn intersect_filters() {
    let a = from_ids(vec![1, 2, 3, 4, 5]);
    let b = from_ids(vec![3, 4, 5, 6, 7]);
    let result = intersect(&a, &b);
    assert_eq!(result.len(), 3);
    assert!(result.contains(3));
    assert!(result.contains(4));
    assert!(result.contains(5));
}

#[test]
fn union_combines() {
    let a = from_ids(vec![1, 2]);
    let b = from_ids(vec![3, 4]);
    let result = union(&a, &b);
    assert_eq!(result.len(), 4);
}

#[test]
fn serialize_roundtrip() {
    let bm = from_ids(0..10000);
    let bytes = serialize(&bm).unwrap();
    let bm2 = deserialize(&bytes).unwrap();
    assert_eq!(bm, bm2);
}

#[test]
fn empty_bitmap() {
    let bm = from_ids(std::iter::empty());
    assert!(bm.is_empty());
    let bytes = serialize(&bm).unwrap();
    let bm2 = deserialize(&bytes).unwrap();
    assert!(bm2.is_empty());
}
