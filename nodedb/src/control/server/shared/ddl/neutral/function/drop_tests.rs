use super::*;

#[test]
fn parse_drop_basic() {
    let parts: Vec<&str> = "DROP FUNCTION normalize_email".split_whitespace().collect();
    let (name, if_exists) = parse_drop_function(&parts).unwrap();
    assert_eq!(name, "normalize_email");
    assert!(!if_exists);
}

#[test]
fn parse_drop_if_exists() {
    let parts: Vec<&str> = "DROP FUNCTION IF EXISTS myf".split_whitespace().collect();
    let (name, if_exists) = parse_drop_function(&parts).unwrap();
    assert_eq!(name, "myf");
    assert!(if_exists);
}

#[test]
fn parse_drop_with_semicolon() {
    let parts: Vec<&str> = "DROP FUNCTION myf;".split_whitespace().collect();
    let (name, _) = parse_drop_function(&parts).unwrap();
    assert_eq!(name, "myf");
}

#[test]
fn parse_drop_too_short() {
    let parts: Vec<&str> = "DROP FUNCTION".split_whitespace().collect();
    assert!(parse_drop_function(&parts).is_err());
}
