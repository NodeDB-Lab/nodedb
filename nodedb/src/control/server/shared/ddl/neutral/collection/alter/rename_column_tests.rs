use super::{is_reserved_key_name, restored_key_name};

fn keys(names: &[&str]) -> Vec<String> {
    names.iter().map(ToString::to_string).collect()
}

#[test]
fn a_declared_key_name_restores_in_its_declared_spelling() {
    let declared = keys(&["ID"]);
    assert_eq!(restored_key_name(&declared, 0, "id").as_deref(), Some("ID"));
    assert_eq!(restored_key_name(&declared, 0, "other"), None);
}

#[test]
fn a_keyless_collection_restores_only_rowid() {
    let rowid = Some(nodedb_types::ROWID_COLUMN);
    assert_eq!(restored_key_name(&[], 0, "_ROWID").as_deref(), rowid);
    assert_eq!(restored_key_name(&[], 0, "rid"), None);
}

#[test]
fn a_composite_key_column_restores_only_its_own_place() {
    let declared = keys(&["a", "b"]);
    assert_eq!(restored_key_name(&declared, 1, "b").as_deref(), Some("b"));
    assert_eq!(restored_key_name(&declared, 1, "a"), None);
}

#[test]
fn only_a_key_name_is_reserved_for_the_key() {
    assert!(is_reserved_key_name(&keys(&["id"]), "ID"));
    assert!(is_reserved_key_name(&keys(&["a", "b"]), "b"));
    assert!(!is_reserved_key_name(&keys(&["id"]), "name"));
    assert!(!is_reserved_key_name(&keys(&["id"]), "_rowid"));
    assert!(is_reserved_key_name(&[], "_RowId"));
    assert!(!is_reserved_key_name(&[], "id"));
}
