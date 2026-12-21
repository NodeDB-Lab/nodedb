use super::*;

fn columns(names: &[&str]) -> Vec<ColumnDef> {
    names
        .iter()
        .map(|name| ColumnDef::nullable(*name, ColumnType::String))
        .collect()
}

/// A list that names the key gets it marked as the primary key.
#[test]
fn a_listed_key_column_becomes_the_primary_key() {
    let mut cols = columns(&["sku", "name"]);
    bind_source_key(&mut cols, "sku", true).expect("the list names the key");
    assert!(cols[0].primary_key);
    assert!(!cols[0].nullable);
    assert!(!cols[1].primary_key);
}

/// A written list that omits the source key is refused, naming the key.
#[test]
fn a_written_list_without_the_key_is_refused() {
    let mut cols = columns(&["name"]);
    let error = bind_source_key(&mut cols, "sku", true).expect_err("the key is missing");
    assert_eq!(error.sqlstate, "42601");
    assert!(error.message.contains("'sku'"), "{}", error.message);
}

/// A schema derived from typeguards gains the key column.
#[test]
fn a_derived_schema_gains_the_key_column() {
    let mut cols = columns(&["name"]);
    bind_source_key(&mut cols, "id", false).expect("the key is prepended");
    assert_eq!(cols[0].name, "id");
    assert!(cols[0].primary_key);
}

/// A written list that keys on another column is refused.
#[test]
fn a_written_list_that_rekeys_is_refused() {
    let mut cols = columns(&["sku", "name"]);
    cols[1].primary_key = true;
    let error = bind_source_key(&mut cols, "sku", true).expect_err("re-keying is refused");
    assert_eq!(error.sqlstate, "42601");
}

/// A system row id may be omitted, and the converted schema keeps one.
#[test]
fn a_rowid_source_may_omit_the_key() {
    let mut cols = columns(&["name"]);
    bind_source_key(&mut cols, ROWID_COLUMN, true).expect("_rowid may be omitted");
    assert_eq!(cols[0].name, ROWID_COLUMN);
    assert_eq!(cols[0].column_type, ColumnType::Int64);
    assert!(cols[0].primary_key);
}

/// A system row id source may key on a column of the list.
#[test]
fn a_rowid_source_may_rekey() {
    let mut cols = columns(&["sku", "name"]);
    cols[0].primary_key = true;
    bind_source_key(&mut cols, ROWID_COLUMN, true).expect("a declared key replaces _rowid");
    assert_eq!(cols.len(), 2);
}

/// Each source type names the column its rows are keyed by.
#[test]
fn source_key_follows_the_source_type() {
    assert_eq!(source_key(&CollectionType::document(), None), "id");
    assert_eq!(source_key(&CollectionType::document(), Some("sku")), "sku");
}
