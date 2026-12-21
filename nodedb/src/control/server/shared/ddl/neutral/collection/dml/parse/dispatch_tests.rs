use super::*;
use crate::control::server::shared::authorization::AuthorizationError;
use crate::types::TenantId;

#[test]
fn authorization_denial_preserves_insufficient_privilege_sqlstate() {
    let error = AuthorizationError::new(
        TenantId::new(1),
        "permission denied on collection".to_owned(),
    );
    let ddl_error = authorization_error_to_ddl(error);

    assert_eq!(ddl_error.sqlstate, "42501");
    assert!(ddl_error.message.contains("permission denied"));
}
