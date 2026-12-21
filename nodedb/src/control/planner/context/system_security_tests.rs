use super::*;

/// The two properties every server-owned plan depends on: superuser
/// authority (so no row policy applies) and no roles (so no redaction rule
/// can match). A regression in either silently changes what internal work
/// is allowed to read.
#[test]
fn the_system_context_is_superuser_and_roleless() {
    let security = SystemPlanSecurity::new(TenantId::new(7), "_system_test");
    assert!(security.identity.is_superuser());
    assert!(security.auth.is_superuser());
    assert!(
        security.auth.roles.is_empty(),
        "a role would let a redaction rule match server-owned work"
    );
    assert_eq!(security.identity.tenant_id, TenantId::new(7));
}
