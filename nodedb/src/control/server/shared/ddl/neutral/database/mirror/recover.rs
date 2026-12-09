// SPDX-License-Identifier: BUSL-1.1

//! Handlers for `ALTER DATABASE <name> MIRROR RESUME` and `MIRROR REBOOTSTRAP`.
//!
//! A failed mirror keeps serving reads at its last ready cut.
//!
//! - `RESUME` retries the link from its replicated positions. It needs a failure
//!   that leaves those positions good: the operator fixed the cause.
//! - `REBOOTSTRAP` starts over, because a position no longer names the source's
//!   log, or a re-issue stopped part way. One metadata commit holds the delete of
//!   every object in the database and the status step. The step clears the cut
//!   state, keeping the fence, so a copy of a former epoch skips on every replica.
//!   Every replica then reclaims each collection's storage before it applies the
//!   next metadata entry, and the new capture's writes name a floor past that
//!   commit. The database's grants stay: they are this cluster's.

use nodedb_types::{MirrorStatus, MirrorStatusStep};

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::metadata_proposer::{propose_catalog_batch_async, propose_catalog_entry_async};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::super::result::{DdlError, DdlResult};
use super::super::gate::require_superuser;
use super::super::support::{ddl_err, status};
use super::super::teardown::plan_database_objects_teardown;

/// The id and status of `name`, once the statement passes its superuser gate.
fn gated_status(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    operation: &str,
) -> Result<(DatabaseId, MirrorStatus), DdlError> {
    let catalog = state.credentials.catalog();
    let db_id = catalog
        .get_database_id_by_name(name)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?;
    require_superuser(
        state,
        identity,
        db_id,
        &format!("ALTER DATABASE {name} MIRROR {operation}"),
    )?;
    let db_id =
        db_id.ok_or_else(|| ddl_err("3D000", format!("database '{name}' does not exist")))?;
    let status = catalog
        .get_database(db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?
        .ok_or_else(|| ddl_err("3D000", format!("database '{name}' does not exist")))?
        .mirror_origin
        .map(|origin| origin.status)
        .ok_or_else(|| {
            ddl_err(
                "0A000",
                format!("database '{name}' is not a mirror database"),
            )
        })?;
    Ok((db_id, status))
}

/// Handle `ALTER DATABASE <name> MIRROR RESUME`. Required role: `Superuser`.
pub async fn resume_mirror(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (db_id, status_val) = gated_status(state, identity, name, "RESUME")?;
    match status_val {
        MirrorStatus::Failed { failure } if failure.is_resumable() => {
            // `Resume` needs a ready cut to return to. Without one the step
            // leaves the status `failed`, so a success answer would be false.
            let ready_cut = state
                .credentials
                .catalog()
                .get_mirror_cut_state(db_id)
                .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?
                .map_or(0, |cut| cut.ready_cut);
            if ready_cut == 0 {
                return Err(ddl_err(
                    "55000",
                    format!(
                        "mirror database '{name}' stopped on: {failure}, before its first cut, \
                         and holds no cut to resume from; run ALTER DATABASE {name} MIRROR \
                         REBOOTSTRAP"
                    ),
                ));
            }
        }
        MirrorStatus::Failed { failure } => {
            return Err(ddl_err(
                "55000",
                format!(
                    "mirror database '{name}' cannot resume after: {failure}; run ALTER DATABASE \
                     {name} MIRROR REBOOTSTRAP"
                ),
            ));
        }
        other => {
            return Err(ddl_err(
                "55000",
                format!("mirror database '{name}' has not failed; its status is {other:?}"),
            ));
        }
    }
    propose_catalog_entry_async(
        state,
        &CatalogEntry::StepMirrorStatus {
            database_id: db_id.as_u64(),
            step: MirrorStatusStep::Resume,
        },
    )
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;
    Ok(status("ALTER DATABASE"))
}

/// Handle `ALTER DATABASE <name> MIRROR REBOOTSTRAP`. Required role: `Superuser`.
pub async fn rebootstrap_mirror(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    if ddl_buffer::is_active() {
        return Err(ddl_err(
            "0A000",
            format!("ALTER DATABASE {name} MIRROR REBOOTSTRAP is not allowed inside a transaction"),
        ));
    }
    let (db_id, status_val) = gated_status(state, identity, name, "REBOOTSTRAP")?;
    ensure_failed_for_rebootstrap(name, status_val)?;

    let mut deferred_err: Option<DdlError> = None;
    propose_catalog_batch_async(state, |catalog| {
        let Some(descriptor) = catalog.get_database(db_id)? else {
            deferred_err = Some(ddl_err(
                "3D000",
                format!("database '{name}' does not exist"),
            ));
            return Ok(Vec::new());
        };
        let Some(origin) = descriptor.mirror_origin else {
            deferred_err = Some(ddl_err(
                "0A000",
                format!("database '{name}' is not a mirror database"),
            ));
            return Ok(Vec::new());
        };
        if let Err(err) = ensure_failed_for_rebootstrap(name, origin.status) {
            deferred_err = Some(err);
            return Ok(Vec::new());
        }
        let entries = plan_database_objects_teardown(catalog, db_id)?;
        Ok(vec![CatalogEntry::RebootstrapMirror {
            database_id: db_id.as_u64(),
            entries,
        }])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;

    if let Some(err) = deferred_err {
        return Err(err);
    }

    let post_status = state
        .credentials
        .catalog()
        .get_database(db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?
        .and_then(|descriptor| descriptor.mirror_origin)
        .map(|origin| origin.status);
    match post_status {
        None => {
            return Err(ddl_err(
                "3D000",
                format!("database '{name}' does not exist"),
            ));
        }
        Some(
            other @ (MirrorStatus::Failed { .. }
            | MirrorStatus::Promoting { .. }
            | MirrorStatus::Promoted),
        ) => {
            return Err(ddl_err(
                "55000",
                format!(
                    "mirror database '{name}' left Failed before rebootstrap applied; \
                     its status is {other:?}"
                ),
            ));
        }
        Some(_) => {}
    }

    Ok(status("ALTER DATABASE"))
}

fn ensure_failed_for_rebootstrap(name: &str, status_val: MirrorStatus) -> Result<(), DdlError> {
    match status_val {
        MirrorStatus::Failed { .. } => Ok(()),
        other => Err(ddl_err(
            "55000",
            format!(
                "mirror database '{name}' has not failed, and a rebuild removes its rows; \
                 its status is {other:?}"
            ),
        )),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::{MirrorFailure, MirrorMode, MirrorOrigin};

    use super::*;
    use crate::control::cluster::test_one_node::boot;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::catalog::database_types::{DatabaseDescriptor, DatabaseStatus};
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};
    use crate::types::TenantId;

    const MIRROR_DB: u64 = 1041;

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn mirror_desc(name: &str, mirror_status: MirrorStatus) -> DatabaseDescriptor {
        let status = match mirror_status {
            MirrorStatus::Promoted => DatabaseStatus::Active,
            _ => DatabaseStatus::Mirroring,
        };
        DatabaseDescriptor {
            id: DatabaseId::new(MIRROR_DB),
            name: name.to_string(),
            status,
            created_at_lsn: 0,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: Some(MirrorOrigin {
                source_cluster: "src".to_string(),
                source_database: DatabaseId::new(10),
                source_database_name: "orders".to_string(),
                mode: MirrorMode::Async,
                status: mirror_status,
            }),
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn rebootstrap_rechecks_failed_status_and_rejects_non_failed_and_txn() {
        let cluster = boot().await;
        let state = std::sync::Arc::clone(&cluster.state);
        let db_id = DatabaseId::new(MIRROR_DB);
        let identity = superuser();

        // Seed a mirror DB in Following state with a collection.
        propose_catalog_entry_async(
            &state,
            &CatalogEntry::PutDatabase(Box::new(mirror_desc(
                "mirror_recovery_test",
                MirrorStatus::Following,
            ))),
        )
        .await
        .expect("put mirror db");
        let mut coll = StoredCollection::stamped_for_test(1, "docs", "nodedb");
        coll.database_id = db_id;
        crate::control::catalog_entry::apply::apply_to(
            &CatalogEntry::PutCollection(Box::new(coll)),
            state.credentials.catalog(),
        )
        .expect("seed collection");

        // Rebootstrap inside explicit transaction must refuse cleanly with 0A000.
        let in_txn_err = conn_scope::scoped(async {
            ddl_buffer::activate();
            let err = rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
                .await
                .expect_err("rebootstrap in txn must fail");
            ddl_buffer::discard();
            err
        })
        .await;
        assert_eq!(in_txn_err.sqlstate, "0A000");

        // Rebootstrap while Following must refuse with 55000 and keep collections intact.
        let err = rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
            .await
            .expect_err("following mirror must refuse rebootstrap");
        assert_eq!(err.sqlstate, "55000");
        assert!(
            state
                .credentials
                .catalog()
                .get_collection(db_id, 1, "docs")
                .expect("read coll")
                .is_some()
        );

        // Transition mirror to Failed and run rebootstrap -> succeeds and clears objects + cut state.
        propose_catalog_entry_async(
            &state,
            &CatalogEntry::StepMirrorStatus {
                database_id: MIRROR_DB,
                step: MirrorStatusStep::Fail {
                    failure: MirrorFailure::SourceDropped,
                },
            },
        )
        .await
        .expect("fail mirror");

        rebootstrap_mirror(&state, &identity, "mirror_recovery_test")
            .await
            .expect("failed mirror rebootstraps");
        let after = state
            .credentials
            .catalog()
            .get_database(db_id)
            .expect("read db")
            .expect("db exists")
            .mirror_origin
            .expect("origin");
        assert!(matches!(after.status, MirrorStatus::Bootstrapping { .. }));
        assert!(
            state
                .credentials
                .catalog()
                .get_collection(db_id, 1, "docs")
                .expect("read coll")
                .is_none_or(|c| !c.is_active)
        );

        cluster.shutdown().await;
    }
}
