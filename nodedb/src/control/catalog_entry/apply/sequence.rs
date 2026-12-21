// SPDX-License-Identifier: BUSL-1.1

//! Apply Sequence catalog entries to `SystemCatalog` redb.

use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::sequence_types::{SequenceState, StoredSequence};
use crate::control::security::catalog::{SystemCatalog, catalog_err};

pub fn put(stored: &StoredSequence, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_sequence(stored).map_err(|e| {
        catalog_err(
            &format!(
                "put_sequence '{}' (database {}, tenant {})",
                stored.name, stored.database_id, stored.tenant_id
            ),
            e,
        )
    })?;
    super::owner::put_parent_owner(
        object_type::SEQUENCE,
        stored.database_id,
        stored.tenant_id,
        &stored.name,
        &stored.owner,
        catalog,
    )
}

pub fn delete(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_sequence(database_id, tenant_id, name)
        .map_err(|e| {
            catalog_err(
                &format!("delete_sequence '{name}' (database {database_id}, tenant {tenant_id})"),
                e,
            )
        })?;
    super::owner::delete_parent_owner(object_type::SEQUENCE, database_id, tenant_id, name, catalog)
}

/// Persist the durable counter state. A lost write rewinds the sequence and
/// reissues identifiers already handed out, so the error propagates.
pub fn put_state(state: &SequenceState, catalog: &SystemCatalog) -> crate::Result<()> {
    catalog.put_sequence_state(state).map_err(|e| {
        catalog_err(
            &format!(
                "put_sequence_state '{}' (database {}, tenant {})",
                state.name, state.database_id, state.tenant_id
            ),
            e,
        )
    })
}

/// Write `next` only over the row `expected` names.
///
/// Every node reads the same row in log order, so each reaches one verdict. A
/// replayed entry finds the row past it and changes nothing.
pub fn reserve_range(
    expected: Option<&SequenceState>,
    next: &SequenceState,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let held = catalog
        .get_sequence_state(next.database_id, next.tenant_id, &next.name)
        .map_err(|e| catalog_err(&format!("get_sequence_state '{}'", next.name), e))?;
    if held.as_ref() != expected {
        return Ok(());
    }
    put_state(next, catalog)
}

#[cfg(test)]
#[path = "sequence_tests.rs"]
mod tests;
