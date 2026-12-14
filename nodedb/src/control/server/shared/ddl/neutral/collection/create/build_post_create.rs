// SPDX-License-Identifier: BUSL-1.1

//! Post-create side effects for `build_and_persist`: vector-field
//! auto-config logging and `SERIAL` sequence auto-creation.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::identity::AuthenticatedIdentity;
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
/// it. The caller commits them with the collection that names them.
pub(in crate::control::server::shared::ddl::neutral::collection) fn serial_sequence_entries(
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection_name: &str,
    serial_fields: &[String],
    now: u64,
) -> Vec<CatalogEntry> {
    serial_fields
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
            CatalogEntry::PutSequence(Box::new(sequence))
        })
        .collect()
}
