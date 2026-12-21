// SPDX-License-Identifier: BUSL-1.1

//! Whole-envelope validation for RESTORE TENANT.
//!
//! Every refusal the restore can raise from the envelope's own content runs
//! here, before the restore proposes anything. A refused envelope leaves the
//! destination catalog unchanged.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_types::backup_envelope::{
    DatabaseBlob, Envelope, SECTION_ORIGIN_CATALOG_ROWS, SECTION_ORIGIN_SOURCE_TOMBSTONES,
    SECTION_ORIGIN_SURROGATE_PK,
};

use crate::Error;
use crate::control::backup::metadata::refuse_unmaterialized_clone;
use crate::control::backup::verify::expect::{Expectation, expect_envelope};
use crate::control::security::catalog::{DatabaseDescriptor, SystemCatalog};
use crate::control::state::SharedState;
use crate::types::{TenantDataSnapshot, TenantId};
use nodedb_types::QuotaRecord;

use super::databases::{decode_databases, require_writable};
use super::sections::{
    decode_collection_blob, decode_collection_section, decode_surrogate_pk_section,
    decode_tombstone_section, merge_sections,
};

/// An envelope every restore step accepts.
pub(super) struct ValidatedEnvelope {
    pub databases: Vec<DatabaseBlob>,
    /// Every data section, merged per source database.
    pub merged: BTreeMap<u64, TenantDataSnapshot>,
    /// What the destination must hold once every row is re-issued.
    pub expectation: Expectation,
}

/// Check the whole envelope against the destination. Proposes nothing.
pub(super) fn validate_envelope(
    state: &SharedState,
    tenant_id: u64,
    env: &Envelope,
) -> Result<ValidatedEnvelope, Error> {
    let catalog = state.credentials.catalog();
    let databases = decode_databases(env)?;
    validate_databases(state, catalog, TenantId::new(tenant_id), &databases)?;

    let listed: BTreeSet<u64> = databases.iter().map(|b| b.database_id).collect();
    validate_metadata_sections(env, tenant_id, &listed)?;
    super::index_records::validate_index_records(catalog, tenant_id, env, &databases)?;

    let merged = merge_sections(&env.sections)?;
    if let Some(source) = merged.keys().find(|source| !listed.contains(source)) {
        return Err(unlisted("a data section", *source));
    }
    super::array_reissue::validate_array_rows(
        catalog,
        TenantId::new(tenant_id),
        env,
        &databases,
        &merged,
    )?;
    // The rows must match the counts and digests the backup recorded.
    let expectation = expect_envelope(state, tenant_id, env, &merged)?;
    Ok(ValidatedEnvelope {
        databases,
        merged,
        expectation,
    })
}

/// Every database the restore maps or creates, and every quota it installs.
fn validate_databases(
    state: &SharedState,
    catalog: &SystemCatalog,
    tenant: TenantId,
    blobs: &[DatabaseBlob],
) -> Result<(), Error> {
    let mut new_quotas = Vec::new();
    for blob in blobs {
        match catalog.get_database_id_by_name(&blob.name)? {
            Some(id) => {
                require_writable(state, id, &blob.name)?;
                if let Some(record) = &blob.tenant_quota
                    && catalog.get_tenant_quota(id, tenant)?.is_none()
                {
                    catalog.check_tenant_quota(id, tenant, record)?;
                }
            }
            None => {
                zerompk::from_msgpack::<DatabaseDescriptor>(&blob.descriptor).map_err(|_| {
                    Error::Internal {
                        detail: format!(
                            "invalid backup format: descriptor of database '{}' is not decodable",
                            blob.name
                        ),
                    }
                })?;
                if let Some(record) = &blob.tenant_quota {
                    // Blobs of the same name land in the same new database.
                    let others: Vec<&QuotaRecord> = blobs
                        .iter()
                        .filter(|other| {
                            other.name == blob.name && other.database_id != blob.database_id
                        })
                        .filter_map(|other| other.tenant_quota.as_ref())
                        .collect();
                    SystemCatalog::check_tenant_quota_in_new_database(
                        blob.database_quota.as_ref(),
                        &others,
                        record,
                    )?;
                }
                if let Some(record) = &blob.database_quota {
                    new_quotas.push(record);
                }
            }
        }
    }
    // The created databases' quotas count against the ceiling together.
    catalog.check_new_database_quotas(&new_quotas, &state.quota_ceiling_snapshot())?;
    Ok(())
}

/// Every catalog row, source tombstone, and surrogate bind decodes, names a
/// listed database, belongs to `tenant_id`, and is restorable.
fn validate_metadata_sections(
    env: &Envelope,
    tenant_id: u64,
    listed: &BTreeSet<u64>,
) -> Result<(), Error> {
    for section in &env.sections {
        match section.origin_node_id {
            SECTION_ORIGIN_CATALOG_ROWS => {
                for blob in decode_collection_section(&section.body)? {
                    if !listed.contains(&blob.database_id) {
                        return Err(unlisted("a catalog row", blob.database_id));
                    }
                    let coll = decode_collection_blob(&blob, tenant_id)?;
                    // A restored row mints its collection name in the destination.
                    crate::control::relation_name::check_relation_name("collection", &coll.name)?;
                    refuse_unmaterialized_clone(&coll)?;
                }
            }
            SECTION_ORIGIN_SOURCE_TOMBSTONES => {
                let tombs = decode_tombstone_section(&section.body)?;
                if let Some(t) = tombs.iter().find(|t| !listed.contains(&t.database_id)) {
                    return Err(unlisted("a source tombstone", t.database_id));
                }
            }
            SECTION_ORIGIN_SURROGATE_PK => {
                for bind in decode_surrogate_pk_section(&section.body)? {
                    if !listed.contains(&bind.database_id) {
                        return Err(unlisted("a surrogate bind", bind.database_id));
                    }
                    if bind.tenant_id != tenant_id {
                        return Err(Error::Internal {
                            detail: format!(
                                "invalid backup format: surrogate bind of '{}' belongs to tenant \
                                 {}, not tenant {tenant_id}",
                                bind.collection, bind.tenant_id
                            ),
                        });
                    }
                }
            }
            _ => {}
        }
    }
    Ok(())
}

fn unlisted(what: &str, source: u64) -> Error {
    Error::Internal {
        detail: format!(
            "invalid backup format: {what} names database {source}, which the backup's \
             database section does not list"
        ),
    }
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
