use nodedb_types::TenantId;

use super::*;

#[test]
fn policy_error_maps_unenforceable_to_0a000_and_authz_to_42501() {
    let unenf = policy_error_to_native(
        1,
        &crate::Error::PolicyUnenforceable {
            detail: "no filter slot".into(),
        },
    );
    assert_eq!(
        unenf.error.as_ref().expect("error payload").code,
        nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED
    );

    let plan_err = policy_error_to_native(
        2,
        &crate::Error::PlanError {
            detail: "unsupported shape".into(),
        },
    );
    assert_eq!(
        plan_err.error.as_ref().expect("error payload").code,
        nodedb_types::error::sqlstate::FEATURE_NOT_SUPPORTED
    );

    let denied = policy_error_to_native(
        3,
        &crate::Error::RejectedAuthz {
            tenant_id: TenantId::new(1),
            resource: "denied".into(),
        },
    );
    assert_eq!(denied.error.as_ref().expect("error payload").code, "42501");
}
