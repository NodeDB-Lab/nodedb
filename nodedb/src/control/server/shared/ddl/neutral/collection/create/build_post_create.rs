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
/// that names them. A name another sequence holds is refused: the put replaces
/// that sequence, and a later drop of the collection removes it.
pub(in crate::control::server::shared::ddl::neutral::collection) fn serial_sequence_entries(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection_name: &str,
    serial_fields: &[String],
    now: u64,
) -> Result<Vec<CatalogEntry>, DdlError> {
    serial_fields
        .iter()
        .map(|field_name| {
            let name = format!("{collection_name}_{field_name}_seq");
            if state.sequence_registry.exists(
                database_id.as_u64(),
                identity.tenant_id.as_u64(),
                &name,
            ) {
                return Err(DdlError::new(
                    "42P07",
                    format!(
                        "sequence \"{name}\" already exists; column '{field_name}' of \
                         '{collection_name}' needs that name for its SERIAL sequence"
                    ),
                ));
            }
            let mut sequence =
                crate::control::security::catalog::sequence_types::StoredSequence::new(
                    database_id.as_u64(),
                    identity.tenant_id.as_u64(),
                    name,
                    identity.username.clone(),
                );
            sequence.created_at = now;
            sequence.owned_by_collection = Some(collection_name.to_string());
            Ok(CatalogEntry::PutSequence(Box::new(sequence)))
        })
        .collect()
}
