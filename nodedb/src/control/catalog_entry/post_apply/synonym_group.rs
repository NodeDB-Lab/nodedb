// SPDX-License-Identifier: BUSL-1.1

//! Synonym group post-apply side effects — sync the in-memory registry.

use std::sync::Arc;

use crate::control::security::catalog::StoredSynonymGroup;
use crate::control::state::SharedState;

pub fn put(stored: StoredSynonymGroup, shared: Arc<SharedState>) {
    shared.synonym_registry.register(stored);
}

/// Register every stored group of a database, for a clone that wrote the rows.
pub fn register_database(database_id: u64, shared: &Arc<SharedState>) {
    match shared
        .credentials
        .catalog()
        .load_synonym_groups_in_database(database_id)
    {
        Ok(groups) => {
            for group in groups {
                put(group, Arc::clone(shared));
            }
        }
        Err(error) => {
            tracing::error!(
                database_id,
                %error,
                "reading cloned synonym groups failed; they stay unregistered"
            );
            crate::diag::registry_row_unread(
                "synonym_group",
                "read_failed",
                database_id,
                Some(&error),
            );
        }
    }
}

pub fn delete(database_id: u64, tenant_id: u64, name: String, shared: Arc<SharedState>) {
    shared
        .synonym_registry
        .unregister(database_id, tenant_id, &name);
}
