// SPDX-License-Identifier: BUSL-1.1

//! Descriptor-version fence shared by local and cross-node dispatch.
//!
//! A plan is stamped at plan time with the descriptor versions it was built
//! against (`GatewayVersionSet`). Holding a descriptor lease does not make
//! that stamp current: a lease grant never compares the requested version
//! against the catalog, so a plan stamped shortly before a DDL committed still
//! acquires its lease afterwards, at the superseded version. Every dispatch
//! path therefore
//! re-compares the stamped versions against the executing node's own catalog
//! before the plan runs.

use std::collections::BTreeMap;

use nodedb_cluster::{DescriptorId, DescriptorKind};

use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// Why a stamped descriptor version set was refused.
#[derive(Debug, thiserror::Error)]
pub enum DescriptorCheckError {
    /// The catalog holds a different version than the plan was built against.
    #[error(
        "descriptor version mismatch on {collection}: plan expected {expected_version}, catalog holds {actual_version}"
    )]
    VersionMismatch {
        collection: String,
        expected_version: u64,
        actual_version: u64,
    },

    /// The catalog read itself failed, so the versions were not compared.
    #[error("catalog lookup failed for {collection}: {detail}")]
    CatalogLookup { collection: String, detail: String },
}

impl From<DescriptorCheckError> for crate::Error {
    fn from(e: DescriptorCheckError) -> Self {
        match e {
            DescriptorCheckError::VersionMismatch { collection, .. } => {
                crate::Error::RetryableSchemaChanged {
                    descriptor: collection,
                }
            }
            DescriptorCheckError::CatalogLookup { collection, detail } => crate::Error::Internal {
                detail: format!("descriptor check for {collection}: {detail}"),
            },
        }
    }
}

/// Compare a plan's stamped `(collection, version)` entries against the local
/// catalog.
///
/// `entries` carries one pair per collection the plan touches — the payload of
/// `GatewayVersionSet` on the local path and of `ExecuteRequest`'s
/// `descriptor_versions` on the remote one.
pub fn check_descriptor_versions<'a, I>(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    entries: I,
) -> Result<(), DescriptorCheckError>
where
    I: IntoIterator<Item = (&'a str, u64)>,
{
    for (collection, expected_version) in entries {
        // A `GatewayVersionSet` also carries synthetic, non-collection
        // entries (permission-tree / RLS tenant versions) so the plan cache
        // can fence on them too — see `version_set::with_extra`. They are
        // never real catalog descriptors, so there is nothing to re-compare
        // here: the gateway plan cache's own key equality already fenced
        // the plan against them at lookup time.
        if collection.starts_with('\0') {
            continue;
        }
        let looked_up = super::version_set::catalog_name(database_id, collection)
            .and_then(|(owner, name)| catalog.get_collection(owner, tenant_id, name));
        match looked_up {
            Ok(Some(stored)) => {
                // A collection created before the metadata applier stamped it
                // still carries 0 in the catalog; planning floors that to 1, so
                // the comparison floors it the same way.
                let actual_version = stored.descriptor_version.max(1);
                if actual_version != expected_version {
                    tracing::debug!(
                        %collection,
                        expected_version,
                        actual_version,
                        "descriptor version mismatch against local catalog"
                    );
                    return Err(DescriptorCheckError::VersionMismatch {
                        collection: collection.to_string(),
                        expected_version,
                        actual_version,
                    });
                }
            }
            Ok(None) => {
                // Version 0 means the plan bound no version for this
                // collection, so there is nothing to fence — an absent
                // collection only conflicts with a bound version.
                if expected_version != 0 {
                    return Err(DescriptorCheckError::VersionMismatch {
                        collection: collection.to_string(),
                        expected_version,
                        actual_version: 0,
                    });
                }
            }
            Err(e) => {
                return Err(DescriptorCheckError::CatalogLookup {
                    collection: collection.to_string(),
                    detail: e.to_string(),
                });
            }
        }
    }
    Ok(())
}

/// Compare a set of held `(descriptor, version)` pairs against the local
/// catalog.
///
/// The pairs come from the descriptor leases a plan took, which name their own
/// database and tenant, so they are grouped by that scope rather than compared
/// against a single assumed one. Only collection descriptors carry a catalog
/// version; other kinds are not collections and are skipped.
pub fn check_descriptor_stamps<'a, I>(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    entries: I,
) -> Result<(), DescriptorCheckError>
where
    I: IntoIterator<
        Item = (
            &'a str,
            crate::control::planner::descriptor_set::DescriptorStamp,
        ),
    >,
{
    for (collection, expected_stamp) in entries {
        if collection.starts_with('\0') {
            continue;
        }
        let looked_up = super::version_set::catalog_name(database_id, collection)
            .and_then(|(owner, name)| catalog.get_collection(owner, tenant_id, name));
        match looked_up {
            Ok(Some(stored)) => {
                let actual_version = stored.descriptor_version.max(1);
                if actual_version != expected_stamp.version
                    || stored.incarnation != expected_stamp.incarnation
                {
                    tracing::debug!(
                        %collection,
                        expected_version = expected_stamp.version,
                        actual_version,
                        "descriptor stamp mismatch against local catalog"
                    );
                    return Err(DescriptorCheckError::VersionMismatch {
                        collection: collection.to_string(),
                        expected_version: expected_stamp.version,
                        actual_version,
                    });
                }
            }
            Ok(None) => {
                if expected_stamp.version != 0 {
                    return Err(DescriptorCheckError::VersionMismatch {
                        collection: collection.to_string(),
                        expected_version: expected_stamp.version,
                        actual_version: 0,
                    });
                }
            }
            Err(e) => {
                return Err(DescriptorCheckError::CatalogLookup {
                    collection: collection.to_string(),
                    detail: e.to_string(),
                });
            }
        }
    }
    Ok(())
}

/// Compare a set of held `(descriptor, stamp)` pairs against the local
/// catalog.
pub fn check_descriptor_holds(
    catalog: &SystemCatalog,
    holds: &[(
        DescriptorId,
        crate::control::planner::descriptor_set::DescriptorStamp,
    )],
) -> Result<(), DescriptorCheckError> {
    let mut by_scope: BTreeMap<
        (u64, u64),
        Vec<(
            &str,
            crate::control::planner::descriptor_set::DescriptorStamp,
        )>,
    > = BTreeMap::new();
    for (id, stamp) in holds {
        if id.kind != DescriptorKind::Collection {
            continue;
        }
        by_scope
            .entry((id.database_id, id.tenant_id))
            .or_default()
            .push((id.name.as_str(), *stamp));
    }

    for ((database_id, tenant_id), entries) in by_scope {
        check_descriptor_stamps(catalog, DatabaseId::new(database_id), tenant_id, entries)?;
    }
    Ok(())
}

/// Re-compare a plan's stamped descriptor versions against this node's own
/// catalog before a local dispatch. A mismatch surfaces as
/// [`crate::Error::RetryableSchemaChanged`], which the gateway's cache-miss
/// retry absorbs by re-planning against fresh state.
pub(super) fn check_local_descriptor_versions(
    shared: &crate::control::state::SharedState,
    tenant_id: crate::types::TenantId,
    database_id: DatabaseId,
    version_set: &super::version_set::GatewayVersionSet,
) -> Result<(), crate::Error> {
    check_descriptor_stamps(
        shared.credentials.catalog(),
        database_id,
        tenant_id.as_u64(),
        version_set
            .iter()
            .map(|(collection, stamp)| (collection.as_str(), *stamp)),
    )?;
    Ok(())
}

#[cfg(test)]
#[path = "version_check_tests.rs"]
mod tests;
