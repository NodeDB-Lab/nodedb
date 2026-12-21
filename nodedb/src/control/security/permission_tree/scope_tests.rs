use super::*;

#[test]
fn a_qualified_name_resolves_to_its_database_scope() {
    let key = TreeKey::from_qualified(DatabaseId::new(7), 1, "7/docs").expect("qualified");
    assert_eq!(key, TreeKey::new(DatabaseId::new(7), 1, "docs"));
    assert_eq!(key.qualified().as_str(), "7/docs");

    let key = TreeKey::from_qualified(DatabaseId::DEFAULT, 1, "docs").expect("bare");
    assert_eq!(key, TreeKey::new(DatabaseId::DEFAULT, 1, "docs"));
}

#[test]
fn a_name_qualified_for_another_database_is_rejected() {
    assert!(TreeKey::from_qualified(DatabaseId::new(7), 1, "8/docs").is_err());
    assert!(TreeKey::from_qualified(DatabaseId::new(7), 1, "docs").is_err());
}

#[test]
fn the_same_name_in_two_databases_is_two_keys() {
    let a = TreeKey::new(DatabaseId::new(7), 1, "docs");
    let b = TreeKey::new(DatabaseId::new(8), 1, "docs");
    assert_ne!(a, b);
    assert_ne!(a.qualified(), b.qualified());
}
