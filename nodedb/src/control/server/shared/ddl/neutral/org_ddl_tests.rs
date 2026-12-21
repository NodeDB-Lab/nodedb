use super::*;

#[test]
fn tenant_clause_refuses_a_missing_or_non_numeric_id() {
    assert_eq!(tenant_clause(&["IN", "TENANT", "7"]).unwrap(), Some(7));
    assert_eq!(tenant_clause(&[]).unwrap(), None);
    for parts in [&["IN", "TENANT"][..], &["IN", "TENANT", "abc"][..]] {
        assert_eq!(tenant_clause(parts).unwrap_err().sqlstate, "42601");
    }
}
