// SPDX-License-Identifier: BUSL-1.1

//! Post-create side effects for `build_and_persist`: vector-field
//! auto-config logging and `SERIAL` sequence auto-creation.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

/// INFO-log every detected vector field so operators can see what
/// the engine auto-configured during a CREATE.
pub(super) fn log_vector_fields(collection_name: &str, fields: &[(String, String)]) {
    let vector_fields =
        crate::control::server::shared::ddl::schema_validation::extract_vector_fields(fields);
    for (field_name, _dim, metric) in &vector_fields {
        tracing::info!(
            name = %collection_name,
            field = %field_name,
            %metric,
            "auto-configuring vector field"
        );
    }
}

/// One `PutSequence` entry per `SERIAL` column, as `CREATE SEQUENCE` builds
/// it, owned by the collection. The caller commits them with the collection
/// that names them, and runs [`refuse_taken_sequences`] again in its plan.
pub(in crate::control::server::shared::ddl::neutral::collection) fn serial_sequence_entries(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection_name: &str,
    serial_fields: &[String],
    now: u64,
) -> Result<Vec<CatalogEntry>, DdlError> {
    let entries: Vec<CatalogEntry> = serial_fields
        .iter()
        .map(|field_name| {
            let mut sequence =
                crate::control::security::catalog::sequence_types::StoredSequence::new(
                    database_id.as_u64(),
                    identity.tenant_id.as_u64(),
                    format!("{collection_name}_{field_name}_seq"),
                    identity.username.clone(),
                );
            sequence.created_at = now;
            sequence.owned_by_collection = Some(collection_name.to_string());
            CatalogEntry::PutSequence(Box::new(sequence))
        })
        .collect();
    refuse_taken_sequences(state, &entries)?;
    Ok(entries)
}

/// Refuse a `SERIAL` sequence of `entries` whose name another sequence holds:
/// the put replaces that sequence, and a later drop of the collection removes
/// it. Run under the DDL preparation lock, no other DDL takes the name before
/// the entries apply.
pub(in crate::control::server::shared::ddl::neutral::collection) fn refuse_taken_sequences(
    state: &SharedState,
    entries: &[CatalogEntry],
) -> Result<(), DdlError> {
    let taken = entries.iter().find_map(|entry| match entry {
        CatalogEntry::PutSequence(sequence)
            if state.sequence_registry.exists(
                sequence.database_id,
                sequence.tenant_id,
                &sequence.name,
            ) =>
        {
            Some(sequence)
        }
        _ => None,
    });
    let Some(sequence) = taken else {
        return Ok(());
    };
    let collection = sequence.owned_by_collection.as_deref().unwrap_or_default();
    Err(DdlError::new(
        "42P07",
        format!(
            "sequence \"{}\" already exists; a SERIAL column of '{collection}' needs that name \
             for its sequence",
            sequence.name
        ),
    ))
}

#[cfg(test)]
#[path = "serial_race_tests.rs"]
mod tests;
