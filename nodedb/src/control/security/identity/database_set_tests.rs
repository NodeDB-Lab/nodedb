use super::*;

#[test]
fn database_set_contains() {
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    let set = DatabaseSet::Some(smallvec::smallvec![db1]);
    assert!(set.contains(db1));
    assert!(!set.contains(db2));
    assert!(DatabaseSet::All.contains(db2));
}

#[test]
fn database_set_intersect_all_all() {
    assert_eq!(
        DatabaseSet::All.intersect(&DatabaseSet::All),
        DatabaseSet::All
    );
}

#[test]
fn database_set_intersect_all_some() {
    let db1 = DatabaseId::new(1);
    let some = DatabaseSet::Some(smallvec::smallvec![db1]);
    assert_eq!(DatabaseSet::All.intersect(&some), some);
}

#[test]
fn database_set_intersect_some_all() {
    let db1 = DatabaseId::new(1);
    let some = DatabaseSet::Some(smallvec::smallvec![db1]);
    assert_eq!(some.intersect(&DatabaseSet::All), some);
}

#[test]
fn database_set_intersect_some_some_overlap() {
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    let a = DatabaseSet::Some(smallvec::smallvec![db1, db2]);
    let b = DatabaseSet::Some(smallvec::smallvec![db1]);
    let result = a.intersect(&b);
    assert_eq!(result, DatabaseSet::Some(smallvec::smallvec![db1]));
}

#[test]
fn database_set_intersect_some_some_disjoint() {
    let db1 = DatabaseId::new(1);
    let db2 = DatabaseId::new(2);
    let a = DatabaseSet::Some(smallvec::smallvec![db1]);
    let b = DatabaseSet::Some(smallvec::smallvec![db2]);
    let result = a.intersect(&b);
    assert_eq!(result, DatabaseSet::Some(smallvec::smallvec![]));
}
