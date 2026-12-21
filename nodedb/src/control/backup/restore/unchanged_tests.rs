use super::*;

fn committed() -> StoredCollection {
    let mut row = StoredCollection::new(1, "orders", "admin");
    row.descriptor_version = 4;
    row.constraint_version = 1;
    row.modification_hlc = nodedb_types::Hlc::new(900, 0);
    row.incarnation = nodedb_types::Hlc::new(100, 0);
    row
}

/// A backed-up row that differs only in the stamp fields changes nothing.
#[test]
fn a_row_differing_only_in_stamps_is_unchanged() {
    let existing = committed();
    let mut restored = existing.clone();
    restored.descriptor_version = 1;
    restored.constraint_version = 0;
    restored.modification_hlc = nodedb_types::Hlc::new(5, 0);
    restored.incarnation = nodedb_types::Hlc::ZERO;
    assert!(leaves_row_unchanged(&existing, &restored).expect("compare"));
}

/// A row that changes the definition is a real put.
#[test]
fn a_changed_definition_is_a_change() {
    let existing = committed();
    let mut restored = existing.clone();
    restored.fields.push(("v".into(), "BIGINT".into()));
    assert!(!leaves_row_unchanged(&existing, &restored).expect("compare"));

    let mut reactivated = existing.clone();
    reactivated.is_active = false;
    assert!(!leaves_row_unchanged(&reactivated, &existing).expect("compare"));
}

/// A put onto a dropped row names a new incarnation, even when the
/// definitions match.
#[test]
fn a_put_onto_an_inactive_row_is_a_change() {
    let mut existing = committed();
    existing.is_active = false;
    let mut restored = existing.clone();
    restored.incarnation = nodedb_types::Hlc::ZERO;
    assert!(!leaves_row_unchanged(&existing, &restored).expect("compare"));
}
