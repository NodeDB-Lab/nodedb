// SPDX-License-Identifier: BUSL-1.1

//! Database descriptor writes, planned under the DDL preparation lock.
//!
//! A `PutDatabase` or `CloneDatabase` entry carries a whole descriptor, and
//! the applier stores it as given. A name check or a descriptor read taken
//! before the lock lets two statements both pass it: two databases take one
//! name, or one statement's descriptor reverts the change of another. The
//! callers check the name and read the descriptor inside the batch plan. The
//! plan runs under the DDL preparation lock and lease, which span the apply,
//! so no other DDL commits between the read and the apply.
//!
//! The applier also refuses a name another database holds. After a
//! replicated batch, [`landed`] reads the row back and reports that refusal.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::resolve_database;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::database_types::DatabaseDescriptor;
use crate::control::state::SharedState;

use super::super::super::result::DdlError;
use super::support::ddl_err;

/// What became of a database entry a batch proposed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Landed {
    /// The entry applied on this node: the database holds the name.
    Applied,
    /// The open transaction buffered the entry for COMMIT.
    Buffered,
    /// The entry committed and the database does not hold the name: the
    /// applier refused it because another database holds the name.
    NameTaken,
}

/// Whether a database other than `own` holds `name`. With `own` `None`, any
/// holder counts.
pub(super) fn name_held_by_other(
    catalog: &SystemCatalog,
    name: &str,
    own: Option<DatabaseId>,
) -> crate::Result<bool> {
    Ok(catalog
        .get_database_id_by_name(name)?
        .is_some_and(|holder| Some(holder) != own))
}

/// The 42P04 refusal for database name `name`.
pub(super) fn already_exists(name: &str) -> DdlError {
    ddl_err("42P04", format!("database '{name}' already exists"))
}

/// What became of the entry that names database `id` `name`, for a batch
/// that ended in `outcome`. A replicated entry landed when row `id` holds
/// `name`.
pub(super) fn landed(
    catalog: &SystemCatalog,
    outcome: BatchOutcome,
    id: DatabaseId,
    name: &str,
) -> Result<Landed, DdlError> {
    match outcome {
        BatchOutcome::Buffered => Ok(Landed::Buffered),
        BatchOutcome::Empty => Err(DdlError::internal(format!(
            "database '{name}': the write planned no catalog entry without an error"
        ))),
        BatchOutcome::Replicated { .. } => {
            let held = catalog
                .get_database(id)
                .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?;
            if held.is_some_and(|row| row.name == name) {
                Ok(Landed::Applied)
            } else {
                Ok(Landed::NameTaken)
            }
        }
    }
}

/// Database `db_id` as the statement sees it now. A database that is gone, or
/// no longer carries `name`, is refused with 3D000.
fn current_descriptor(
    catalog: &SystemCatalog,
    name: &str,
    db_id: DatabaseId,
) -> Result<DatabaseDescriptor, DdlError> {
    let committed = catalog
        .get_database(db_id)
        .map_err(|e| DdlError::from_error_in_context("catalog read failed", &e))?;
    resolve_database(db_id, committed)
        .filter(|row| row.name == name)
        .ok_or_else(|| ddl_err("3D000", format!("database '{name}' does not exist")))
}

/// Rewrite database `name`, id `db_id`, with `change`, under the DDL
/// preparation lock.
///
/// The plan reads the descriptor again under the lock and passes it to
/// `change`. An error from `change` is returned and nothing is proposed.
/// Returns the proposed descriptor and the batch outcome.
pub(super) async fn propose_descriptor_change<F>(
    state: &SharedState,
    name: &str,
    db_id: DatabaseId,
    change: F,
) -> Result<(DatabaseDescriptor, BatchOutcome), DdlError>
where
    F: FnOnce(&SystemCatalog, &mut DatabaseDescriptor) -> Result<(), DdlError>,
{
    let mut deferred_err: Option<DdlError> = None;
    let mut planned: Option<DatabaseDescriptor> = None;
    let batch = propose_catalog_batch_async(state, |catalog| {
        let built = current_descriptor(catalog, name, db_id)
            .and_then(|mut descriptor| change(catalog, &mut descriptor).map(|()| descriptor));
        match built {
            Ok(descriptor) => {
                planned = Some(descriptor.clone());
                Ok(vec![CatalogEntry::PutDatabase(Box::new(descriptor))])
            }
            Err(err) => {
                deferred_err = Some(err);
                Ok(Vec::new())
            }
        }
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))?;
    if let Some(err) = deferred_err {
        return Err(err);
    }
    let Some(descriptor) = planned else {
        return Err(DdlError::internal(format!(
            "database '{name}': a proposed batch carried no planned descriptor"
        )));
    };
    Ok((descriptor, batch.outcome))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::control::security::catalog::database_types::DatabaseStatus;
    use crate::control::security::credential::store::CredentialStore;

    fn open_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
        let tmp = tempfile::tempdir().expect("tmpdir");
        let store = Arc::new(
            CredentialStore::open(&tmp.path().join("system.redb")).expect("open credential store"),
        );
        (store, tmp)
    }

    fn descriptor(id: u64, name: &str) -> DatabaseDescriptor {
        DatabaseDescriptor {
            id: DatabaseId::new(id),
            name: name.to_string(),
            status: DatabaseStatus::Active,
            created_at_lsn: 0,
            quota_ref: 0,
            parent_clone: None,
            mirror_origin: None,
            audit_dml: nodedb_types::AuditDmlMode::None,
            idle_session_timeout_secs: 0,
        }
    }

    #[test]
    fn a_name_is_held_only_by_another_database() {
        let (credentials, _tmp) = open_catalog();
        let catalog = credentials.catalog();
        catalog.put_database(&descriptor(7, "a")).expect("seed a");
        assert!(name_held_by_other(catalog, "a", None).expect("lookup"));
        assert!(name_held_by_other(catalog, "a", Some(DatabaseId::new(8))).expect("lookup"));
        assert!(!name_held_by_other(catalog, "a", Some(DatabaseId::new(7))).expect("lookup"));
        assert!(!name_held_by_other(catalog, "b", None).expect("lookup"));
    }

    /// A replicated entry whose row does not hold the name was refused, and
    /// surfaces as 42P04.
    #[test]
    fn a_replicated_entry_lands_only_when_its_row_holds_the_name() {
        let (credentials, _tmp) = open_catalog();
        let catalog = credentials.catalog();
        catalog.put_database(&descriptor(7, "a")).expect("seed a");
        let replicated = BatchOutcome::Replicated { log_index: 3 };
        let applied = landed(catalog, replicated, DatabaseId::new(7), "a").expect("read");
        assert_eq!(applied, Landed::Applied);
        let refused = landed(catalog, replicated, DatabaseId::new(8), "a").expect("read");
        assert_eq!(refused, Landed::NameTaken);
        let buffered = landed(catalog, BatchOutcome::Buffered, DatabaseId::new(8), "a");
        assert_eq!(buffered.expect("buffered"), Landed::Buffered);
        let err =
            landed(catalog, BatchOutcome::Empty, DatabaseId::new(8), "a").expect_err("empty batch");
        assert_ne!(err.sqlstate, "42P04");
        assert_eq!(already_exists("a").sqlstate, "42P04");
    }

    /// A database renamed since the statement resolved it is gone under the
    /// statement's name.
    #[test]
    fn a_renamed_database_is_missing_under_its_old_name() {
        let (credentials, _tmp) = open_catalog();
        let catalog = credentials.catalog();
        catalog.put_database(&descriptor(7, "b")).expect("seed b");
        let err = current_descriptor(catalog, "a", DatabaseId::new(7)).expect_err("renamed");
        assert_eq!(err.sqlstate, "3D000");
        let row = current_descriptor(catalog, "b", DatabaseId::new(7)).expect("current");
        assert_eq!(row.id, DatabaseId::new(7));
    }
}
