use super::*;

/// A typed error behind a context prefix keeps its own SQLSTATE.
#[test]
fn an_error_in_context_keeps_its_sqlstate() {
    let missing = crate::Error::CollectionNotFound {
        tenant_id: crate::types::TenantId::new(1),
        collection: "orders".into(),
    };
    match error_to_pg_in_context("catalog read", &missing) {
        PgWireError::UserError(info) => {
            assert_eq!(info.code, sqlstate::UNDEFINED_TABLE);
            assert!(
                info.message.starts_with("catalog read: "),
                "{}",
                info.message
            );
        }
        other => panic!("expected a user error, got {other:?}"),
    }
}
