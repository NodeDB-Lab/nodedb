use super::*;

/// Rejects a stored constraint no write can judge. Turns red when
/// `holds_subquery` answers `Ok(false)` for an unsupported form.
#[test]
fn rejects_unsupported_subquery_checks_before_persistence() {
    assert!(holds_subquery("NEW.role IN (SELECT name FROM roles)").expect("supported"));
    assert!(!holds_subquery("NEW.lo <= NEW.hi").expect("no subquery"));
    assert!(!holds_subquery("NEW.note <> 'SELECT x FROM y'").expect("a literal holds no subquery"));
    for check in [
        "NEW.role IN (SELECT name FROM roles) OR true",
        "EXISTS (SELECT 1 FROM roles)",
        "NEW.qty < (SELECT qty FROM limits)",
        "NEW.role IN (SELECT name FROM roles WHERE org = NEW.org)",
    ] {
        let error = holds_subquery(check).expect_err(check);
        assert_eq!(error.sqlstate, "0A000", "{check}");
    }
}

#[test]
fn strip_new_prefix_preserves_string_literals() {
    assert_eq!(
        strip_new_prefix_for_validation("NEW.tag = 'NEW.keep' AND NEW.lo <= NEW.hi"),
        "tag = 'NEW.keep' AND lo <= hi"
    );
}
