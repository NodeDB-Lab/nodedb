use super::*;

#[test]
fn names_are_fixed_length_and_plain() {
    let long = "c".repeat(1000);
    for name in ["value", "", "a/b", "../x", long.as_str()] {
        let col = column_file_name(name);
        assert_eq!(col.len(), 36);
        assert!(nodedb_types::is_plain_path_component(&col), "{col}");
        assert_eq!(symbol_file_name(name).len(), 36);
    }
}

#[test]
fn distinct_names_get_distinct_files() {
    assert_ne!(column_file_name("value"), column_file_name("value2"));
    assert_ne!(column_file_name("value"), symbol_file_name("value"));
}
