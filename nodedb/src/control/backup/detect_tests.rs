use super::*;

#[test]
fn detects_backup() {
    assert_eq!(
        detect("COPY (BACKUP TENANT 7) TO STDOUT"),
        Some(CopyIntent::BackupTenant {
            tenant: CopyTenantTarget::Id(7)
        })
    );
}

#[test]
fn detects_backup_with_trailing_semicolon_and_whitespace() {
    assert_eq!(
        detect("  copy ( backup tenant 42 ) to stdout ;  "),
        Some(CopyIntent::BackupTenant {
            tenant: CopyTenantTarget::Id(42)
        })
    );
}

#[test]
fn detects_backup_and_restore_by_name() {
    assert_eq!(
        detect("COPY (BACKUP TENANT Acme) TO STDOUT"),
        Some(CopyIntent::BackupTenant {
            tenant: CopyTenantTarget::Name("Acme".into())
        })
    );
    assert_eq!(
        detect("COPY (BACKUP TENANT 'alpha') TO STDOUT"),
        Some(CopyIntent::BackupTenant {
            tenant: CopyTenantTarget::Name("alpha".into())
        })
    );
    assert_eq!(
        detect("COPY tenant_restore(Acme) FROM STDIN FORCE DRY RUN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Name("Acme".into()),
            dry_run: true,
            force: true,
        })
    );
    assert_eq!(
        detect("COPY tenant_restore('alpha') FROM STDIN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Name("alpha".into()),
            dry_run: false,
            force: false,
        })
    );
}

#[test]
fn detects_restore() {
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: false,
            force: false
        })
    );
}

#[test]
fn detects_restore_dry_run() {
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN DRY RUN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: true,
            force: false
        })
    );
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN DRYRUN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: true,
            force: false
        })
    );
}

#[test]
fn detects_restore_force() {
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN FORCE"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: false,
            force: true
        })
    );
}

#[test]
fn detects_restore_force_and_dry_run_any_order() {
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN FORCE DRY RUN"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: true,
            force: true
        })
    );
    assert_eq!(
        detect("COPY tenant_restore(7) FROM STDIN DRY RUN FORCE"),
        Some(CopyIntent::RestoreTenant {
            tenant: CopyTenantTarget::Id(7),
            dry_run: true,
            force: true
        })
    );
}

#[test]
fn rejects_unknown_restore_modifier() {
    assert_eq!(detect("COPY tenant_restore(7) FROM STDIN BOGUS"), None);
}

#[test]
fn rejects_legacy_path_form() {
    assert_eq!(detect("BACKUP TENANT 7 TO '/tmp/x.bak'"), None);
    assert_eq!(detect("RESTORE TENANT 7 FROM '/tmp/x.bak'"), None);
}

#[test]
fn rejects_garbage() {
    assert_eq!(detect("SELECT 1"), None);
    assert_eq!(detect("COPY tenant_restore"), None);
    assert_eq!(detect("COPY (BACKUP TENANT ) TO STDOUT"), None);
    assert_eq!(detect("COPY (BACKUP TENANT '') TO STDOUT"), None);
    assert_eq!(detect("COPY (BACKUP TENANT a b) TO STDOUT"), None);
    assert_eq!(detect("COPY (BACKUP TENANT -1) TO STDOUT"), None);
    assert_eq!(detect("COPY (BACKUP TENANT 7) TO STDIN"), None);
}
