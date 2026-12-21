use super::*;

#[test]
fn incarnation_is_stable_across_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let first = load_or_mint_incarnation(dir.path()).unwrap();
    let again = load_or_mint_incarnation(dir.path()).unwrap();
    assert_eq!(first, again);
    assert_eq!(first.as_str().len(), 32);
}

#[test]
fn a_wiped_data_directory_mints_a_new_incarnation() {
    let before = tempfile::tempdir().unwrap();
    let after = tempfile::tempdir().unwrap();
    assert_ne!(
        load_or_mint_incarnation(before.path()).unwrap(),
        load_or_mint_incarnation(after.path()).unwrap()
    );
}

#[test]
fn a_corrupt_incarnation_file_is_an_error_not_a_new_id() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join(INCARNATION_FILE), b"not-hex").unwrap();
    assert!(load_or_mint_incarnation(dir.path()).is_err());
}

#[test]
fn a_node_with_no_data_directory_writes_no_incarnation() {
    assert!(load_or_mint_incarnation(std::path::Path::new("")).is_err());
    assert!(!std::path::Path::new(INCARNATION_FILE).exists());
}
