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
#[path = "recover_tests.rs"]
mod tests;
