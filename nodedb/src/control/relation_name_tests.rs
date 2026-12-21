use super::*;

#[test]
fn a_name_with_a_separator_is_refused() {
    for name in ["7/x", "/x", "x/", ""] {
        let err = check_relation_name("collection", name).expect_err(name);
        assert!(
            matches!(err, crate::Error::BadRequest { .. }),
            "{name}: {err}"
        );
    }
}

#[test]
fn a_bare_name_is_accepted() {
    assert!(check_relation_name("collection", "orders").is_ok());
    assert!(check_relation_name("array", "grid-1").is_ok());
}
