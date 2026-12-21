use super::*;

#[test]
fn rejects_compound_subquery_checks_before_persistence() {
    assert!(validate_subquery_pattern("NEW.role IN (SELECT name FROM roles)").is_ok());
    assert!(validate_subquery_pattern("NEW.role IN (SELECT name FROM roles) OR true").is_err());
}

#[test]
fn strip_new_prefix_preserves_string_literals() {
    assert_eq!(
        strip_new_prefix_for_validation("NEW.tag = 'NEW.keep' AND NEW.lo <= NEW.hi"),
        "tag = 'NEW.keep' AND lo <= hi"
    );
}
