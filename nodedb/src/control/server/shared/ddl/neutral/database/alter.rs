// SPDX-License-Identifier: BUSL-1.1

//! Handler for `ALTER DATABASE <name> <operation>`.
//!
//! Every per-operation privilege gate, catalog read, catalog propose,
//! live-cache / enforcement-component update, and audit record runs here.
//! The result is the protocol-neutral [`DdlResult`]. `MATERIALIZE` and
//! `PROMOTE` delegate to the `materialize` / `mirror::promote` handlers.

use crate::control::server::shared::ddl::neutral::rewrite_propose::propose_rewrite;
use nodedb_sql::ddl_ast::AlterDatabaseOperation;
use nodedb_types::{DatabaseId, QuotaRecord};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::catalog_overlay::resolve_database_quota;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::database_types::DatabaseDescriptor;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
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
            // The record is merged under the lock, so two SET QUOTA statements
            // of different fields both stay. `before` is the row the merge
            // started from, for the audit diff. The ceiling is the live
            // `[server]` one, and the catalog layer enforces the
            // sum-of-database-quotas invariant against it.
            let ceiling = state.quota_ceiling_snapshot();
            let mut before = QuotaRecord::DEFAULT;
            let (_, record) = propose_rewrite(
                state,
                |catalog| {
                    let row = resolve_database_quota(db_id, catalog.get_database_quota(db_id)?);
                    Ok(Some(row.unwrap_or(QuotaRecord::DEFAULT)))
                },
                DdlError::internal("quota read planned no row"),
                |record| {
                    before = record.clone();
                    record.merge(spec);
                    catalog
                        .check_database_quota(db_id, record, &ceiling)
                        .map_err(|e| DdlError::from_error(&e))?;
                    Ok(Vec::new())
                },
                |record| CatalogEntry::PutDatabaseQuota {
                    db_id: db_id.as_u64(),
                    record: Box::new(record),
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
#[path = "alter_tests.rs"]
mod tests;
