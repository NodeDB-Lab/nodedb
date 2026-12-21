use super::*;

#[test]
fn insert_take_round_trip() {
    let table = PendingDdlTable::new();
    table.insert(7, Vec::new(), Hlc::default());
    assert!(table.contains(7));
    let record = table.take(7).expect("record present");
    assert!(record.objects.is_empty());
    assert!(!table.contains(7));
}

#[test]
fn take_unknown_token_is_none() {
    let table = PendingDdlTable::new();
    assert!(table.take(99).is_none());
}

#[test]
fn get_does_not_remove() {
    let table = PendingDdlTable::new();
    table.insert(3, Vec::new(), Hlc::default());
    assert!(table.get(3).is_some());
    assert!(table.contains(3), "get must not remove the record");
}
