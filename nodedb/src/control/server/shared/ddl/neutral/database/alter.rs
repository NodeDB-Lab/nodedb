// SPDX-License-Identifier: BUSL-1.1

//! Handler for `ALTER DATABASE <name> <operation>`.
//!
//! Every per-operation privilege gate, catalog read, catalog propose,
//! live-cache / enforcement-component update, and audit record runs here.
//! The result is the protocol-neutral [`DdlResult`]. `MATERIALIZE` and
//! `PROMOTE` delegate to the `materialize` / `mirror::promote` handlers.

use nodedb_sql::ddl_ast::AlterDatabaseOperation;
use nodedb_types::{DatabaseId, QuotaRecord};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::database_types::DatabaseDescriptor;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::super::replicate::propose_and_apply_async;
use super::descriptor_propose::{
    Landed, already_exists, landed, name_held_by_other, propose_descriptor_change,
};
use super::gate::{require_cluster_admin, require_database_owner};
use super::support::{ddl_err, status};

fn resolve_descriptor(
    catalog: &SystemCatalog,
    name: &str,
    db_id: Option<DatabaseId>,
) -> Result<(DatabaseId, DatabaseDescriptor), DdlError> {
    let db_id =
        db_id.ok_or_else(|| ddl_err("3D000", format!("database '{name}' does not exist")))?;
    // A name row whose descriptor is gone is a database a concurrent DROP
    // removed between the two reads.
    let descriptor = catalog
        .get_database(db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?
        .ok_or_else(|| ddl_err("3D000", format!("database '{name}' does not exist")))?;
    Ok((db_id, descriptor))
}

/// Handle `ALTER DATABASE <name> <operation>`.
///
/// Required role varies by operation (see per-arm gates below). Every arm gates
/// authorization before failing with `3D000` on a missing database.
pub async fn alter_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    operation: &AlterDatabaseOperation,
) -> Result<Vec<DdlResult>, DdlError> {
    match operation {
        AlterDatabaseOperation::Materialize => {
            return super::materialize::alter_database_materialize(state, identity, name).await;
        }
        AlterDatabaseOperation::MirrorResume => {
            return super::mirror::recover::resume_mirror(state, identity, name).await;
        }
        AlterDatabaseOperation::MirrorRebootstrap => {
            return super::mirror::recover::rebootstrap_mirror(state, identity, name).await;
        }
        AlterDatabaseOperation::Promote => {
            return super::mirror::promote::promote_database(state, identity, name).await;
        }
        _ => {}
    }

    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name(name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?;

    match operation {
        AlterDatabaseOperation::Rename { new_name } => {
            // Required role: DatabaseOwner(db) or Superuser.
            require_database_owner(
                state,
                identity,
                db_id,
                &format!("ALTER DATABASE {name} RENAME"),
            )?;
            let (db_id, _descriptor) = resolve_descriptor(catalog, name, db_id)?;
            // The target name is checked under the DDL preparation lock, so a
            // concurrent create or rename cannot take it between the check
            // and the apply.
            let (_, outcome) =
                propose_descriptor_change(state, name, db_id, |catalog, descriptor| {
                    let taken =
                        name_held_by_other(catalog, new_name, Some(db_id)).map_err(|e| {
                            DdlError::from_error_in_context("catalog lookup failed", &e)
                        })?;
                    if taken {
                        return Err(already_exists(new_name));
                    }
                    descriptor.name = new_name.clone();
                    Ok(())
                })
                .await?;
            if landed(catalog, outcome, db_id, new_name)? == Landed::NameTaken {
                return Err(already_exists(new_name));
            }

            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::DatabaseRenamed,
                None,
                Some(db_id),
                &identity.username,
                &format!("ALTER DATABASE {name} RENAME TO {new_name}"),
            );
        }

        AlterDatabaseOperation::SetQuota(spec) => {
            // Required role: ClusterAdmin or Superuser.
            require_cluster_admin(
                state,
                identity,
                db_id,
                &format!("ALTER DATABASE {name} SET QUOTA"),
            )?;
            let (db_id, _descriptor) = resolve_descriptor(catalog, name, db_id)?;
            // Load existing record (or DEFAULT) — kept verbatim for the audit
            // before/after diff so operators can reconstruct what changed.
            let before = catalog
                .get_database_quota(db_id)
                .map_err(|e| DdlError::from_error_in_context("quota read failed", &e))?
                .unwrap_or(QuotaRecord::DEFAULT);
            let mut record = before.clone();
            record.merge(spec);

            // Snapshot the live cluster-wide ceiling configured at startup
            // from `[server]` config; the catalog layer enforces the
            // sum-of-database-quotas invariant against it.
            let ceiling = state.quota_ceiling_snapshot();
            catalog
                .check_database_quota(db_id, &record, &ceiling)
                .map_err(|e| DdlError::from_error(&e))?;

            // Replicated: every node writes the row and installs the quota in
            // its live enforcement components via post-apply.
            propose_and_apply_async(
                state,
                &CatalogEntry::PutDatabaseQuota {
                    db_id: db_id.as_u64(),
                    record: Box::new(record.clone()),
                },
            )
            .await?;

            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::DatabaseQuotaChanged,
                None,
                Some(db_id),
                &identity.username,
                &format!(
                    "ALTER DATABASE {name} SET QUOTA — before: [{}] — after: [{}]",
                    before.audit_summary(),
                    record.audit_summary()
                ),
            );
        }

        AlterDatabaseOperation::SetDefault => {
            // Required role: ClusterAdmin or Superuser.
            require_cluster_admin(
                state,
                identity,
                db_id,
                &format!("ALTER DATABASE {name} SET DEFAULT"),
            )?;
            let _ = resolve_descriptor(catalog, name, db_id)?;
            // The per-user default database field lives on AuthenticatedIdentity;
            // the canonical wiring is `ALTER USER <name> SET DEFAULT DATABASE <db>`,
            // which is owned by the user-management DDL path, not this one.
            return Err(ddl_err(
                "0A000",
                "ALTER DATABASE SET DEFAULT is not yet implemented; \
                 use ALTER USER <name> SET DEFAULT DATABASE <db>",
            ));
        }

        AlterDatabaseOperation::SetAuditDml(mode) => {
            // Required role: ClusterAdmin or Superuser.
            require_cluster_admin(
                state,
                identity,
                db_id,
                &format!("ALTER DATABASE {name} SET AUDIT_DML"),
            )?;
            let (db_id, _descriptor) = resolve_descriptor(catalog, name, db_id)?;
            // The descriptor is read again under the DDL preparation lock, so
            // a concurrent rename or setting change is kept.
            propose_descriptor_change(state, name, db_id, |_catalog, descriptor| {
                descriptor.audit_dml = *mode;
                Ok(())
            })
            .await?;

            // Update live cache so the Event Plane consumer sees the new mode
            // without a restart.
            state.audit_dml_cache.set(db_id, *mode);

            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::DatabaseAuditDmlChanged,
                None,
                Some(db_id),
                &identity.username,
                &format!("ALTER DATABASE {name} SET AUDIT_DML = {mode}",),
            );
        }

        AlterDatabaseOperation::SetIdleTimeout(secs) => {
            // Required role: ClusterAdmin or Superuser.
            require_cluster_admin(
                state,
                identity,
                db_id,
                &format!("ALTER DATABASE {name} SET IDLE_TIMEOUT"),
            )?;
            let (db_id, _descriptor) = resolve_descriptor(catalog, name, db_id)?;
            // The descriptor is read again under the DDL preparation lock, so
            // a concurrent rename or setting change is kept.
            let mut before = 0;
            propose_descriptor_change(state, name, db_id, |_catalog, descriptor| {
                before = descriptor.idle_session_timeout_secs;
                descriptor.idle_session_timeout_secs = *secs;
                Ok(())
            })
            .await?;

            // Update the live idle-timeout cache so the sweep loop sees the
            // new value immediately without a restart.
            state.idle_timeout_cache.set(db_id, *secs);

            state.audit_record_with_db(
                crate::control::security::audit::AuditEvent::DatabaseIdleTimeoutChanged,
                None,
                Some(db_id),
                &identity.username,
                &format!("ALTER DATABASE {name} SET IDLE_TIMEOUT = {secs} (was {before})"),
            );
        }

        AlterDatabaseOperation::Materialize
        | AlterDatabaseOperation::MirrorResume
        | AlterDatabaseOperation::MirrorRebootstrap
        | AlterDatabaseOperation::Promote => {
            unreachable!("delegated before catalog lookup");
        }
    }

    Ok(status("ALTER DATABASE"))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::database_types::DatabaseStatus;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;
    use nodedb_types::{AuditDmlMode, QuotaSpec};

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("alter.wal")).expect("open test wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 16);
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        let cat = state.credentials.catalog();
        cat.bootstrap_default_database().expect("bootstrap default");
        cat.put_database(&DatabaseDescriptor {
            id: DatabaseId::new(2),
            name: "existing_db".into(),
            status: DatabaseStatus::Active,
            created_at_lsn: 1,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: None,
            audit_dml: AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        })
        .expect("put existing_db");
        (dir, state)
    }

    #[tokio::test]
    async fn all_alter_database_forms_close_existence_oracle() {
        let (_dir, state) = test_state();
        let rw = AuthenticatedIdentity::new_regular(
            12,
            "rw",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        );
        let ca = AuthenticatedIdentity::new_regular(
            13,
            "ca",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::ClusterAdmin],
            None,
            DatabaseSet::All,
        );

        let ops = [
            AlterDatabaseOperation::Rename {
                new_name: "new_name".into(),
            },
            AlterDatabaseOperation::SetQuota(QuotaSpec::default()),
            AlterDatabaseOperation::SetDefault,
            AlterDatabaseOperation::SetAuditDml(AuditDmlMode::All),
            AlterDatabaseOperation::SetIdleTimeout(60),
            AlterDatabaseOperation::Materialize,
            AlterDatabaseOperation::Promote,
            AlterDatabaseOperation::MirrorResume,
            AlterDatabaseOperation::MirrorRebootstrap,
        ];

        for op in &ops {
            let e_exist = alter_database(&state, &rw, "existing_db", op)
                .await
                .expect_err("rw denied on existing");
            let e_miss = alter_database(&state, &rw, "missing_db", op)
                .await
                .expect_err("rw denied on missing");
            assert_eq!(e_exist.sqlstate, "42501", "op={op:?}");
            assert_eq!(e_miss.sqlstate, "42501", "op={op:?}");
            assert_eq!(
                e_exist.message.replace("existing_db", "X"),
                e_miss.message.replace("missing_db", "X")
            );
        }

        // ClusterAdmin cannot run owner/superuser forms on either existing or missing DBs.
        for op in [
            &AlterDatabaseOperation::Rename {
                new_name: "n2".into(),
            },
            &AlterDatabaseOperation::Promote,
            &AlterDatabaseOperation::MirrorResume,
            &AlterDatabaseOperation::MirrorRebootstrap,
        ] {
            let e_exist = alter_database(&state, &ca, "existing_db", op)
                .await
                .expect_err("ca denied on existing");
            let e_miss = alter_database(&state, &ca, "missing_db", op)
                .await
                .expect_err("ca denied on missing");
            assert_eq!(e_exist.sqlstate, "42501");
            assert_eq!(e_miss.sqlstate, "42501");
            assert_eq!(
                e_exist.message.replace("existing_db", "X"),
                e_miss.message.replace("missing_db", "X")
            );
        }

        // Superuser gets 3D000 for all missing DBs.
        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "su",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        for op in &ops {
            let err = alter_database(&state, &su, "missing_db", op)
                .await
                .expect_err("su gets 3D000");
            assert_eq!(err.sqlstate, "3D000", "op={op:?} got {err:?}");
        }
    }
}
