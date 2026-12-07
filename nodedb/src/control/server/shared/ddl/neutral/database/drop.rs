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

    // ── Teardown ──────────────────────────────────────────────────────────────
    let collections = catalog
        .load_all_collections(db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog scan failed", &e))?;

    if !cascade && !collections.is_empty() {
        return Err(ddl_err(
            "2BP01",
            format!(
                "database '{name}' has {} collection(s); \
                 use CASCADE to drop all collections automatically",
                collections.len()
            ),
        ));
    }
    // Arrays register per node, so this node's array catalog is the one to
    // read. Every node drops its own arrays when it applies the drop.
    let arrays = catalog
        .load_all_arrays()
        .map_err(|e| DdlError::from_error_in_context("array catalog scan failed", &e))?
        .into_iter()
        .filter(|entry| entry.array_id.database_id == db_id)
        .count();
    if !cascade && arrays > 0 {
        return Err(ddl_err(
            "2BP01",
            format!(
                "database '{name}' has {arrays} array(s); \
                 use CASCADE to drop them automatically"
            ),
        ));
    }

    // Best-effort operator trail of the attempt: this row is buffered and can
    // be lost in a crash. The durable record is the proposer's `ActionIntent`
    // row, which syncs before the propose below and refuses the statement if
    // it fails.
    state.audit_record_with_db(
        crate::control::security::audit::AuditEvent::DatabaseDropped,
        None,
        Some(db_id),
        &identity.username,
        &format!("DROP DATABASE {name}"),
    );

    // One metadata commit removes every object of the database and then the
    // database, on every node. The plan is rebuilt under the DDL preparation
    // lease, so a collection created after the check above is still refused
    // without CASCADE.
    propose_catalog_batch_async(state, |catalog| {
        if !cascade {
            refuse_if_collections(catalog, db_id, name)?;
        }
        plan_database_teardown(catalog, db_id)
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;

    Ok(status("DROP DATABASE"))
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
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::types::TenantId;
    use crate::wal::WalManager;

    fn test_state() -> (tempfile::TempDir, Arc<SharedState>) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("drop.wal")).expect("open test wal"),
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
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        })
        .expect("put existing_db");
        (dir, state)
    }

    #[tokio::test]
    async fn drop_database_gates_before_default_if_exists_or_3d000() {
        let (_dir, state) = test_state();
        let owner = AuthenticatedIdentity::new_regular(
            11,
            "owner2",
            TenantId::new(1),
            AuthMethod::ScramSha256,
            vec![Role::DatabaseOwner(DatabaseId::new(2)), Role::ClusterAdmin],
            None,
            DatabaseSet::All,
        );

        for if_exists in [false, true] {
            let err_exist = drop_database(&state, &owner, "existing_db", if_exists, false)
                .await
                .expect_err("non-superuser denied");
            let err_miss = drop_database(&state, &owner, "missing_db", if_exists, false)
                .await
                .expect_err("non-superuser denied even with IF EXISTS");
            let err_default = drop_database(&state, &owner, "default", if_exists, false)
                .await
                .expect_err("non-superuser denied on default");
            assert_eq!(err_exist.sqlstate, "42501");
            assert_eq!(err_miss.sqlstate, "42501");
            assert_eq!(err_default.sqlstate, "42501");
            assert_eq!(
                err_exist.message.replace("existing_db", "X"),
                err_miss.message.replace("missing_db", "X")
            );
            assert_eq!(
                err_exist.message.replace("existing_db", "X"),
                err_default.message.replace("default", "X")
            );
        }

        let su = AuthenticatedIdentity::new_internal_service(
            1,
            "su",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        let su_miss = drop_database(&state, &su, "missing_db", false, false)
            .await
            .expect_err("superuser sees 3D000");
        assert_eq!(su_miss.sqlstate, "3D000");
        assert!(
            drop_database(&state, &su, "missing_db", true, false)
                .await
                .is_ok()
        );
        let su_default = drop_database(&state, &su, "default", false, false)
            .await
            .expect_err("superuser sees immutable default rejection");
        assert_eq!(su_default.sqlstate, "0A000");
    }
}
