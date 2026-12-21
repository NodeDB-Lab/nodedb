use super::*;

#[test]
fn a_plan_collection_drops_its_qualifier() {
    let db = DatabaseId::new(7);
    assert_eq!(relation_grant_name(db, "7/orders").expect("own"), "orders");
}

#[test]
fn a_provider_relation_stays_bare() {
    let db = DatabaseId::new(7);
    assert_eq!(
        relation_grant_name(db, "_system.audit_log").expect("bare"),
        "_system.audit_log"
    );
}

#[test]
fn a_foreign_name_is_refused() {
    assert!(relation_grant_name(DatabaseId::new(7), "8/orders").is_err());
}
