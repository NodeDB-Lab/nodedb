// SPDX-License-Identifier: BUSL-1.1

//! Handler for `CREATE [IF NOT EXISTS] DATABASE <name> [WITH (...)]`.
//!
//! The database id comes from `allocate_database_id`, which replicates it
//! through the metadata log. The descriptor is proposed through metadata
//! Raft.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::descriptor_propose::{Landed, already_exists, landed, name_held_by_other};
use super::gate::require_cluster_admin;
use super::support::{ddl_err, status};

/// Options accepted in `CREATE DATABASE ... WITH (...)`. Resolving them here
/// up front makes the unknown-key error path explicit and keeps the descriptor
/// builder a pure function of the parsed options.
#[derive(Debug, Default)]
struct CreateDatabaseOptions {
    /// Quota reference id; `0` means "inherit global default".
    quota_id: u64,
}

fn parse_create_options(options: &[(String, String)]) -> Result<CreateDatabaseOptions, DdlError> {
    let mut out = CreateDatabaseOptions::default();
    for (k, v) in options {
        match k.to_ascii_lowercase().as_str() {
            "quota_id" | "quota" => {
                out.quota_id = v.parse::<u64>().map_err(|_| {
                    ddl_err(
                        "22023",
                        format!("CREATE DATABASE: invalid {k}='{v}' (expected unsigned integer)"),
                    )
                })?;
            }
            other => {
                return Err(ddl_err(
                    "0A000",
                    format!("CREATE DATABASE: unsupported WITH option '{other}'"),
                ));
            }
        }
    }
    Ok(out)
}

/// Handle `CREATE [IF NOT EXISTS] DATABASE <name> [WITH (...)]`.
///
/// Required role: `ClusterAdmin` or `Superuser`.
pub async fn create_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    if_not_exists: bool,
    options: &[(String, String)],
) -> Result<Vec<DdlResult>, DdlError> {
    require_cluster_admin(state, identity, None, &format!("CREATE DATABASE {name}"))?;

    let opts = parse_create_options(options)?;

    let catalog = state.credentials.catalog();

    // Check for duplicate name.
    match catalog.get_database_id_by_name(name) {
        Ok(Some(_)) => {
            if if_not_exists {
                return Ok(status("CREATE DATABASE"));
            }
            return Err(ddl_err(
                "42P04",
                format!("database '{name}' already exists"),
            ));
        }
        Ok(None) => {}
        Err(e) => {
            return Err(DdlError::from_error_in_context("catalog lookup failed", &e));
        }
    }

    let db_id = crate::control::database::allocate_database_id(state)
        .await
        .map_err(|e| DdlError::from_error_in_context("database id allocation failed", &e))?;

    // Stamp the descriptor with the next WAL LSN. This is the LSN the very
    // next WAL append on this server will receive; it is monotonically
    // greater than any record observed before this DDL ran and gives the
    // descriptor a well-ordered creation point relative to the WAL.
    let created_at_lsn = state.wal.next_lsn().as_u64();

    let descriptor = DatabaseDescriptor {
        id: db_id,
        name: name.to_string(),
        status: DatabaseStatus::Active,
        created_at_lsn,
        quota_ref: opts.quota_id,
        parent_clone: None,
        mirror_origin: None,
        audit_dml: nodedb_types::AuditDmlMode::None,
        idle_session_timeout_secs: 0,
    };

    // The name is checked again under the DDL preparation lock, so two
    // concurrent creates of one name cannot both commit. A loser wastes the
    // id it allocated.
    let mut deferred_err: Option<DdlError> = None;
    let mut if_not_exists_noop = false;
    let batch = propose_catalog_batch_async(state, |catalog| {
        if name_held_by_other(catalog, name, None)? {
            if if_not_exists {
                if_not_exists_noop = true;
            } else {
                deferred_err = Some(already_exists(name));
            }
            return Ok(Vec::new());
        }
        Ok(vec![CatalogEntry::PutDatabase(Box::new(descriptor))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;
    if if_not_exists_noop {
        return Ok(status("CREATE DATABASE"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }
    if landed(catalog, batch.outcome, db_id, name)? == Landed::NameTaken {
        if if_not_exists {
            return Ok(status("CREATE DATABASE"));
        }
        return Err(already_exists(name));
    }

    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DatabaseCreated,
        None,
        Some(db_id),
        &identity.username,
        &format!("CREATE DATABASE {name}"),
    );

    Ok(status("CREATE DATABASE"))
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
