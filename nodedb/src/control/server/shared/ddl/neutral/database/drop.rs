// SPDX-License-Identifier: BUSL-1.1

//! Handler for `DROP [IF EXISTS] DATABASE <name> [CASCADE | FORCE]`.
//!
//! Every catalog removal of the drop, the objects inside the database and the
//! descriptor itself, travels in one metadata commit built by
//! [`plan_database_teardown`]. Each node applies it, reclaims the dropped
//! collections' storage, and replays it as one unit after a restart.

use nodedb_types::DatabaseId;

use crate::control::maintenance::clone_materializer::{CloneMaterializerHandle, force_materialize};
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::gate::require_superuser;
use super::support::{ddl_err, status};
use super::teardown::plan_database_teardown;

/// Handle `DROP [IF EXISTS] DATABASE <name> [CASCADE | FORCE]`.
///
/// Required role: `Superuser`.
pub async fn drop_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    if_exists: bool,
    cascade: bool,
) -> Result<Vec<DdlResult>, DdlError> {
    let catalog = state.credentials.catalog();

    // Resolve optional id so the denial audit carries it when present, then
    // check authorization before revealing `default`, `IF EXISTS`, or `3D000`.
    let db_id = catalog
        .get_database_id_by_name(name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?;

    require_superuser(state, identity, db_id, &format!("DROP DATABASE {name}"))?;

    // `default` is immutable — cannot be dropped.
    if name.eq_ignore_ascii_case("default") {
        return Err(DdlError::cannot_drop_default_database(
            "cannot drop the built-in 'default' database",
        ));
    }

    let Some(db_id) = db_id else {
        if if_exists {
            return Ok(status("DROP DATABASE"));
        }
        return Err(ddl_err(
            "3D000",
            format!("database '{name}' does not exist"),
        ));
    };

    // Guard: `default` identity check by id (rename resilience).
    if db_id == DatabaseId::DEFAULT {
        return Err(DdlError::cannot_drop_default_database(
            "cannot drop the built-in 'default' database",
        ));
    }

    // ── Orphan protection ─────────────────────────────────────────────────────
    //
    // Check whether any live clones depend on this database as their source.
    // If dependents exist and `cascade` is false, reject immediately.
    // If dependents exist and `cascade` is true, block-materialize each one
    // before proceeding.
    let dependent_ids = catalog
        .get_live_clone_children(db_id)
        .map_err(|e| DdlError::from_error_in_context("lineage check failed", &e))?;

    if !dependent_ids.is_empty() {
        if !cascade {
            let id_list: Vec<String> = dependent_ids
                .iter()
                .map(|id| id.as_u64().to_string())
                .collect();
            return Err(DdlError::clone_dependency(format!(
                "database '{}' cannot be dropped: {} clone(s) depend on it \
                 (database ids: {}); use FORCE or CASCADE to materialize them first",
                name,
                dependent_ids.len(),
                id_list.join(", ")
            )));
        }

        // FORCE path: materialize each dependent clone so it is no longer
        // backed by this source, then proceed with the drop.
        //
        // Crash safety: if the server dies mid-force-drop, the dependents
        // retain their `Materializing { .. }` status and finish on restart.
        // The original DROP command is retried by the caller, which will
        // succeed once the dependents are fully materialized.
        //
        // The copies precede the drop's catalog entry, so they need their own record.
        super::super::audit_intent::record_action_intent(
            state,
            identity,
            None,
            &format!("DROP DATABASE {name} materializes its dependent clones"),
        )?;
        for dep_id in &dependent_ids {
            let handle = CloneMaterializerHandle::new(*dep_id);
            // Awaited on this handler's runtime.
            force_materialize(*dep_id, state, catalog, Some(&handle))
                .await
                .map_err(|e| match e {
                    // Gated until per-engine row copy lands — surface `0A000`
                    // (`feature_not_supported`) so clients know not to retry.
                    crate::Error::BadRequest { detail } => ddl_err("0A000", detail),
                    // Any other error keeps the class the SQLSTATE table
                    // gives it.
                    other => DdlError::from_error_in_context(
                        &format!(
                            "force materialization of dependent clone {} failed",
                            dep_id.as_u64()
                        ),
                        &other,
                    ),
                })?;
        }
    }

    // One metadata commit removes every object of the database and then the
    // database, on every node. Existence, live clone children, collections,
    // and arrays are rechecked under the DDL preparation lock and lease so a
    // concurrent CLONE DATABASE or CREATE ARRAY cannot slip past DROP DATABASE.
    let mut deferred_err: Option<DdlError> = None;
    let mut if_exists_noop = false;
    propose_catalog_batch_async(state, |catalog| {
        match catalog.get_database_id_by_name(name)? {
            Some(current_id) if current_id == db_id => {}
            _ => {
                if if_exists {
                    if_exists_noop = true;
                } else {
                    deferred_err = Some(ddl_err(
                        "3D000",
                        format!("database '{name}' does not exist"),
                    ));
                }
                return Ok(Vec::new());
            }
        }
        // CASCADE materialized `dependent_ids` above. A clone made since then
        // still depends on this database and refuses the drop.
        if let Err(err) = refuse_if_live_clone_children(catalog, db_id, name, &dependent_ids)? {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }
        if !cascade {
            refuse_if_collections(catalog, db_id, name)?;
            if let Err(err) = refuse_if_arrays(catalog, db_id, name)? {
                deferred_err = Some(err);
                return Ok(Vec::new());
            }
        }
        plan_database_teardown(catalog, db_id)
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;

    if if_exists_noop {
        return Ok(status("DROP DATABASE"));
    }
    if let Some(err) = deferred_err {
        return Err(err);
    }

    // Best-effort operator trail of the drop: the durable record is the
    // proposer's `ActionIntent` row synced before the commit above.
    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DatabaseDropped,
        None,
        Some(db_id),
        &identity.username,
        &format!("DROP DATABASE {name}"),
    );

    Ok(status("DROP DATABASE"))
}

/// Refuse dropping `db_id` while a live clone child outside `materialized`
/// still depends on it.
fn refuse_if_live_clone_children(
    catalog: &SystemCatalog,
    db_id: DatabaseId,
    name: &str,
    materialized: &[DatabaseId],
) -> crate::Result<Result<(), DdlError>> {
    let mut dependent_ids = catalog.get_live_clone_children(db_id)?;
    dependent_ids.retain(|id| !materialized.contains(id));
    if dependent_ids.is_empty() {
        return Ok(Ok(()));
    }
    let id_list: Vec<String> = dependent_ids
        .iter()
        .map(|id| id.as_u64().to_string())
        .collect();
    Ok(Err(DdlError::clone_dependency(format!(
        "database '{}' cannot be dropped: {} clone(s) depend on it \
         (database ids: {}); use FORCE or CASCADE to materialize them first",
        name,
        dependent_ids.len(),
        id_list.join(", ")
    ))))
}

/// Refuse a drop without CASCADE of a database that holds arrays.
fn refuse_if_arrays(
    catalog: &SystemCatalog,
    db_id: DatabaseId,
    name: &str,
) -> crate::Result<Result<(), DdlError>> {
    let arrays = catalog
        .load_all_arrays()?
        .into_iter()
        .filter(|entry| entry.array_id.database_id == db_id)
        .count();
    if arrays > 0 {
        return Ok(Err(ddl_err(
            "2BP01",
            format!(
                "database '{name}' has {arrays} array(s); \
                 use CASCADE to drop them automatically"
            ),
        )));
    }
    Ok(Ok(()))
}

/// Refuse a drop without CASCADE of a database that holds collections.
fn refuse_if_collections(
    catalog: &SystemCatalog,
    db_id: DatabaseId,
    name: &str,
) -> crate::Result<()> {
    let collections = catalog.load_all_collections(db_id)?;
    let Some(first) = collections.first() else {
        return Ok(());
    };
    Err(crate::Error::DependentObjectsExist {
        tenant_id: first.tenant_id,
        root_kind: "database",
        root_name: name.to_string(),
        dependent_count: collections.len(),
        dependents: collections
            .iter()
            .map(|c| ("collection".to_string(), c.name.clone()))
            .collect(),
    })
}

#[cfg(test)]
#[path = "drop_tests.rs"]
mod tests;
