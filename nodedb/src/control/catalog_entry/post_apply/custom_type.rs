// SPDX-License-Identifier: BUSL-1.1

//! Custom type post-apply side effects — sync the in-memory registry.

use std::sync::Arc;

use crate::control::security::catalog::StoredCustomType;
use crate::control::state::SharedState;

pub fn put(stored: StoredCustomType, shared: Arc<SharedState>) {
    register_written(stored.database_id, stored.tenant_id, &stored.name, &shared);
}

/// Register every stored type of a database, for a clone that wrote the rows.
pub fn register_database(database_id: u64, shared: &SharedState) {
    match shared
        .credentials
        .catalog()
        .load_custom_types_in_database(database_id)
    {
        Ok(types) => {
            for stored in types {
                shared.custom_type_registry.register(stored);
            }
        }
        Err(error) => {
            tracing::error!(
                database_id,
                %error,
                "reading cloned custom types failed; they stay unresolvable"
            );
            crate::diag::registry_row_unread(
                "custom_type",
                "read_failed",
                database_id,
                Some(&error),
            );
        }
    }
}

pub fn delete(database_id: u64, tenant_id: u64, name: String, shared: Arc<SharedState>) {
    shared
        .custom_type_registry
        .unregister(database_id, tenant_id, &name);
}

/// Register the record the apply step wrote, read back from the catalog.
///
/// The proposed entry carries no OID — the catalog assigns it. Registering the
/// entry's copy would let a pgwire client decode one type's values as
/// another's, so a row that cannot be read back is left unregistered and the
/// type stops resolving until the next reload.
pub fn register_written(database_id: u64, tenant_id: u64, name: &str, shared: &SharedState) {
    match shared
        .credentials
        .catalog()
        .get_custom_type(database_id, tenant_id, name)
    {
        Ok(Some(written)) => shared.custom_type_registry.register(written),
        Ok(None) => {
            tracing::error!(
                database_id,
                tenant_id,
                name,
                "custom type is missing from the catalog after apply; it stays unresolvable"
            );
            crate::diag::registry_row_unread("custom_type", "missing_row", database_id, None)
        }
        Err(e) => {
            tracing::error!(
                database_id,
                tenant_id,
                name,
                error = %e,
                "reading back the applied custom type failed; it stays unresolvable"
            );
            crate::diag::registry_row_unread("custom_type", "read_failed", database_id, Some(&e));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::credential::CredentialStore;
    use crate::wal::WalManager;

    fn unbooted_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let credentials = Arc::new(
            CredentialStore::open(&dir.path().join("system.redb")).expect("open credential store"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new_with_credentials(dispatcher, wal, credentials, false)
            .expect("construct shared state");
        (state, dir)
    }

    /// A type the catalog does not hold after its apply files one report and
    /// leaves the registry without it.
    #[tokio::test]
    async fn a_missing_row_after_apply_records_one_capture() {
        let reports = tempfile::tempdir().expect("reports directory");
        assert!(
            faultbox::init(
                faultbox::Config::new("nodedb-test", "0.0.0", reports.path())
                    .install_panic_hook(false),
            ),
            "this test must be the first initializer of the recorder"
        );
        let (state, _dir) = unbooted_state();

        register_written(0, 1, "absent_type", &state);

        let filed: u64 = faultbox::reader::list(reports.path())
            .expect("list reports")
            .iter()
            .filter(|group| {
                group.first.domain_kind.as_deref() == Some("nodedb.registry_row_unread")
            })
            .map(faultbox::reader::Group::occurrences)
            .sum();
        assert_eq!(filed, 1, "one report for the missing row");
        assert!(!state.custom_type_registry.exists(0, 1, "absent_type"));
    }
}
