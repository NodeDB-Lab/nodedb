// SPDX-License-Identifier: BUSL-1.1

//! Apply User catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::{StoredUser, SystemCatalog, catalog_err};
use crate::control::security::role_assignment;

use super::outcome::ApplyOutcome;

/// Write the user, unless an active user names a role that is neither built
/// in nor defined in its tenant at this log position. The statement checked
/// before proposing; a role dropped after that check and before this entry
/// committed is caught here, on every node alike.
pub fn put(stored: &StoredUser, catalog: &SystemCatalog) -> crate::Result<ApplyOutcome> {
    if stored.is_active {
        let roles = catalog.load_all_roles()?;
        if let Err(refusal) = role_assignment::check_stored_user(stored, &roles) {
            tracing::warn!(
                user = %stored.username,
                %refusal,
                "catalog_entry: user entry refused; it names an undefined role"
            );
            return Ok(ApplyOutcome::Refused(refusal.into()));
        }
    }
    catalog
        .put_user_advancing_next_user_id(stored)
        .map_err(|e| catalog_err(&format!("put_user '{}'", stored.username), e))?;
    Ok(ApplyOutcome::Applied)
}

/// Fully remove the user record and its direct permission grants from redb.
/// `delete_user` is idempotent — a missing record on a fresh follower succeeds
/// (redb `remove` tolerates it).
pub fn delete(username: &str, catalog: &SystemCatalog) -> crate::Result<()> {
    let grantee = format!("user:{username}");
    catalog
        .delete_permissions_for_grantee(&grantee)
        .map_err(|e| catalog_err(&format!("delete_permissions_for_grantee '{grantee}'"), e))?;
    catalog
        .delete_user(username)
        .map_err(|e| catalog_err(&format!("delete_user '{username}'"), e))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replicated_user(user_id: u64, username: &str) -> StoredUser {
        StoredUser {
            user_id,
            username: username.to_string(),
            tenant_id: 1,
            password_hash: String::new(),
            scram_salt: Vec::new(),
            scram_salted_password: Vec::new(),
            roles: vec!["readonly".to_string()],
            is_superuser: false,
            is_active: true,
            is_service_account: true,
            created_at: 1,
            updated_at: 1,
            password_expires_at: 0,
            must_change_password: false,
            password_changed_at: 1,
            default_database_id: 0,
            accessible_databases: Vec::new(),
            superuser_since: 0,
        }
    }

    #[test]
    fn replicated_put_user_persists_monotonic_next_user_id_in_redb() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("system.redb");

        {
            let catalog = SystemCatalog::open(&path).expect("open catalog");
            assert_eq!(catalog.load_next_user_id().expect("initial counter"), 1);

            let outcome = put(&replicated_user(19, "replica_high"), &catalog).expect("apply user");
            assert_eq!(outcome, ApplyOutcome::Applied);
            assert_eq!(catalog.load_next_user_id().expect("advanced counter"), 20);

            // An out-of-order / lower user ID replay must not move next_user_id backward.
            let outcome = put(&replicated_user(4, "replica_low"), &catalog).expect("apply user");
            assert_eq!(outcome, ApplyOutcome::Applied);
            assert_eq!(catalog.load_next_user_id().expect("monotonic counter"), 20);
        }

        let reopened = SystemCatalog::open(&path).expect("reopen catalog");
        assert_eq!(
            reopened
                .load_next_user_id()
                .expect("counter persists across reopen"),
            20
        );
    }

    #[test]
    fn delete_user_removes_user_grants_only_and_passes_integrity_on_reopen() {
        use crate::control::cluster::recovery_check::integrity::verify_redb_integrity;
        use crate::control::security::catalog::{StoredPermission, StoredRole};

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("system.redb");

        {
            let catalog = SystemCatalog::open(&path).expect("open catalog");
            assert_eq!(
                put(&replicated_user(1, "doomed"), &catalog).expect("put doomed"),
                ApplyOutcome::Applied
            );
            assert_eq!(
                put(&replicated_user(2, "keeper"), &catalog).expect("put keeper"),
                ApplyOutcome::Applied
            );
            catalog
                .put_role(&StoredRole {
                    name: "doomed".to_string(),
                    tenant_id: 1,
                    parent: String::new(),
                    created_at: 1,
                })
                .expect("put role sharing username");

            let perm = |target: &str, grantee: &str, permission: &str| StoredPermission {
                target: target.to_string(),
                grantee: grantee.to_string(),
                permission: permission.to_string(),
                granted_by: "admin".to_string(),
                granted_at: 1,
            };
            catalog
                .put_permission(&perm("collection:0:1:docs", "user:doomed", "write"))
                .unwrap();
            catalog
                .put_permission(&perm("collection:0:1:notes", "user:doomed", "read"))
                .unwrap();
            catalog
                .put_permission(&perm("collection:0:1:docs", "user:keeper", "write"))
                .unwrap();
            catalog
                .put_permission(&perm("collection:0:1:docs", "doomed", "read"))
                .unwrap();

            delete("doomed", &catalog).expect("delete user");
        }

        let reopened = SystemCatalog::open(&path).expect("reopen catalog");
        let remaining = reopened.load_all_permissions().expect("load perms");
        assert_eq!(remaining.len(), 2, "unexpected permissions: {remaining:?}");
        assert!(remaining.iter().all(|p| p.grantee != "user:doomed"));
        assert!(remaining.iter().any(|p| p.grantee == "user:keeper"));
        assert!(remaining.iter().any(|p| p.grantee == "doomed"));

        let violations = verify_redb_integrity(&reopened);
        assert!(
            violations.is_empty(),
            "integrity violations: {violations:?}"
        );
    }
}
