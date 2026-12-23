use super::*;

#[test]
fn a_permission_that_leaves_stored_state_as_it_is_counts_as_a_read() {
    for permission in [Permission::Read, Permission::Monitor, Permission::Execute] {
        assert_eq!(
            UsageAccess::from(permission),
            UsageAccess::Read,
            "{permission:?}"
        );
    }
}

#[test]
fn every_other_permission_counts_as_a_write() {
    for permission in [
        Permission::Write,
        Permission::Create,
        Permission::Drop,
        Permission::Alter,
        Permission::Admin,
        Permission::Backup,
    ] {
        assert_eq!(
            UsageAccess::from(permission),
            UsageAccess::Write,
            "{permission:?}"
        );
    }
}
