use super::*;

#[test]
fn a_bare_or_own_qualified_name_resolves_bare() {
    let db = DatabaseId::new(7);
    assert_eq!(request_collection(db, "Orders").expect("bare"), "orders");
    assert_eq!(request_collection(db, "7/orders").expect("own"), "orders");
}

#[test]
fn another_database_qualifier_is_a_bad_request() {
    let err = request_collection(DatabaseId::DEFAULT, "7/orders").expect_err("foreign");
    assert!(matches!(err, crate::Error::BadRequest { .. }), "{err}");
    let err = request_collection(DatabaseId::new(7), "a/b").expect_err("stray");
    assert!(matches!(err, crate::Error::BadRequest { .. }), "{err}");
}
