// SPDX-License-Identifier: BUSL-1.1

//! Batch ordering helpers for [`super::descriptor_stamp`].
//!
//! When a transactional DDL batch mutates the same descriptor twice, the second
//! entry cannot seed its version from committed state; it advances from the
//! preceding entry in the batch.

use nodedb_types::Hlc;

use crate::control::catalog_entry::CatalogEntry;

/// The `(database, tenant, name)` a versioned collection entry mutates. A soft
/// delete shares this key with the puts, so `CREATE t; DROP t;` is one descriptor.
fn collection_key(entry: &CatalogEntry) -> Option<(u64, u64, &str)> {
    match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            Some((
                stored.database_id.as_u64(),
                stored.tenant_id,
                stored.name.as_str(),
            ))
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            ..
        }
        | CatalogEntry::PurgeCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => Some((*database_id, *tenant_id, name.as_str())),
        _ => None,
    }
}

pub(super) fn same_descriptor(prior: &CatalogEntry, current: &CatalogEntry) -> bool {
    if let (Some(prior_key), Some(current_key)) = (collection_key(prior), collection_key(current)) {
        return prior_key == current_key;
    }
    match (prior, current) {
        (CatalogEntry::PutMaterializedView(a), CatalogEntry::PutMaterializedView(b)) => {
            a.database_id == b.database_id && a.tenant_id == b.tenant_id && a.name == b.name
        }
        (CatalogEntry::PutFunction(a), CatalogEntry::PutFunction(b)) => {
            a.database_id == b.database_id && a.tenant_id == b.tenant_id && a.name == b.name
        }
        (CatalogEntry::PutProcedure(a), CatalogEntry::PutProcedure(b)) => {
            a.database_id == b.database_id && a.tenant_id == b.tenant_id && a.name == b.name
        }
        (CatalogEntry::PutTrigger(a), CatalogEntry::PutTrigger(b)) => {
            a.database_id == b.database_id && a.tenant_id == b.tenant_id && a.name == b.name
        }
        (CatalogEntry::PutSequence(a), CatalogEntry::PutSequence(b)) => {
            a.tenant_id == b.tenant_id && a.name == b.name
        }
        (CatalogEntry::PutContinuousAggregate(a), CatalogEntry::PutContinuousAggregate(b)) => {
            a.database_id == b.database_id && a.tenant_id == b.tenant_id && a.name == b.name
        }
        _ => false,
    }
}

pub(super) fn advance_after(prior: &CatalogEntry, current: CatalogEntry) -> CatalogEntry {
    match (prior, current) {
        (
            CatalogEntry::PutCollection(prior) | CatalogEntry::PutCollectionIfAbsent(prior),
            CatalogEntry::PutCollection(mut current),
        ) => {
            advance_collection(prior, &mut current);
            CatalogEntry::PutCollection(current)
        }
        (
            CatalogEntry::PutCollection(prior) | CatalogEntry::PutCollectionIfAbsent(prior),
            CatalogEntry::PutCollectionIfAbsent(mut current),
        ) => {
            advance_collection(prior, &mut current);
            CatalogEntry::PutCollectionIfAbsent(current)
        }
        (
            CatalogEntry::PutMaterializedView(prior),
            CatalogEntry::PutMaterializedView(mut current),
        ) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutMaterializedView(current)
        }
        (CatalogEntry::PutFunction(prior), CatalogEntry::PutFunction(mut current)) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutFunction(current)
        }
        (CatalogEntry::PutProcedure(prior), CatalogEntry::PutProcedure(mut current)) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutProcedure(current)
        }
        (CatalogEntry::PutTrigger(prior), CatalogEntry::PutTrigger(mut current)) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutTrigger(current)
        }
        (CatalogEntry::PutSequence(prior), CatalogEntry::PutSequence(mut current)) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutSequence(current)
        }
        (
            CatalogEntry::PutContinuousAggregate(prior),
            CatalogEntry::PutContinuousAggregate(mut current),
        ) => {
            current.descriptor_version = prior.descriptor_version.saturating_add(1);
            CatalogEntry::PutContinuousAggregate(current)
        }
        (CatalogEntry::PurgeCollection { .. }, CatalogEntry::PutCollection(mut current)) => {
            // A purge deletes the row from redb before the re-create applies,
            // so the new incarnation starts at descriptor version 1.
            current.descriptor_version = 1;
            CatalogEntry::PutCollection(current)
        }
        (
            CatalogEntry::PurgeCollection { .. },
            CatalogEntry::PutCollectionIfAbsent(mut current),
        ) => {
            current.descriptor_version = 1;
            CatalogEntry::PutCollectionIfAbsent(current)
        }
        (
            CatalogEntry::DeactivateCollection {
                descriptor_version: prior_version,
                ..
            },
            CatalogEntry::PutCollection(mut current),
        ) => {
            // A soft delete leaves the constraint set untouched.
            current.descriptor_version = prior_version.saturating_add(1);
            CatalogEntry::PutCollection(current)
        }
        (
            CatalogEntry::DeactivateCollection {
                descriptor_version: prior_version,
                ..
            },
            CatalogEntry::PutCollectionIfAbsent(mut current),
        ) => {
            current.descriptor_version = prior_version.saturating_add(1);
            CatalogEntry::PutCollectionIfAbsent(current)
        }
        (
            prior,
            CatalogEntry::DeactivateCollection {
                database_id,
                tenant_id,
                name,
                modification_hlc,
                ..
            },
        ) => CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            descriptor_version: collection_version(prior).saturating_add(1),
            modification_hlc,
        },
        (_, current) => current,
    }
}

/// The version a preceding batch entry stamped, or `0` when it is not a
/// versioned collection mutation.
fn collection_version(entry: &CatalogEntry) -> u64 {
    match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            stored.descriptor_version
        }
        CatalogEntry::DeactivateCollection {
            descriptor_version, ..
        } => *descriptor_version,
        _ => 0,
    }
}

fn advance_collection(
    prior: &crate::control::security::catalog::StoredCollection,
    current: &mut crate::control::security::catalog::StoredCollection,
) {
    current.descriptor_version = prior.descriptor_version.saturating_add(1);
    // A later put of a row an earlier entry of the batch leaves active keeps
    // that entry's incarnation.
    if prior.is_active && prior.incarnation != Hlc::ZERO {
        current.incarnation = prior.incarnation;
    }
    let prior_set = crate::control::security::catalog::collection_constraints(prior);
    let current_set = crate::control::security::catalog::collection_constraints(current);
    current.constraint_version = if prior_set == current_set {
        prior.constraint_version
    } else {
        prior.constraint_version.saturating_add(1)
    };
}
