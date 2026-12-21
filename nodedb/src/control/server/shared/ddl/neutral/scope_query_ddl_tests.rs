use super::*;

#[test]
fn backup_grant_is_kept() {
    let (grants, includes) =
        parse_scope_changes(&["GRANTS", "BACKUP", "ON", "'tenant:1',"]).unwrap();
    assert_eq!(
        grants,
        Some(vec![("backup".to_string(), "tenant:1".to_string())])
    );
    assert_eq!(includes, None);
}

#[test]
fn unread_clause_does_not_clear_the_grants() {
    for parts in [
        &["GRANTS"][..],
        &["GRANTS", "BOGUS", "ON", "c"][..],
        &["GRANTS", "READ", "c"][..],
        &["INCLUDE"][..],
    ] {
        assert_eq!(parse_scope_changes(parts).unwrap_err().sqlstate, "42601");
    }
}
