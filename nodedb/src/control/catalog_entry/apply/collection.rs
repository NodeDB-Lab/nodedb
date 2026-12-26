// SPDX-License-Identifier: BUSL-1.1

//! Apply Collection catalog entries to `SystemCatalog` redb.

use nodedb_types::DatabaseId;
use tracing::debug;

use super::outcome::{ApplyOutcome, ApplyRefusal};
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::{StoredCollection, SystemCatalog, catalog_err};

pub fn put(stored: &StoredCollection, catalog: &SystemCatalog) -> crate::Result<()> {
    reap_clone_aux_on_materialize(stored, catalog)?;
    catalog
        .put_collection(stored.database_id, stored)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "put_collection '{}' (database {}, tenant {})",
                    stored.name,
                    stored.database_id.as_u64(),
                    stored.tenant_id
                ),
                e,
            )
        })?;
    super::owner::put_parent_owner(
        object_type::COLLECTION,
        stored.database_id.as_u64(),
        stored.tenant_id,
        &stored.name,
        &stored.owner,
        catalog,
    )?;
    // An index is only observable while its collection is. `UNDROP COLLECTION`
    // reaches here with `is_active = true`, which restores the indexes the
    // soft-delete hid.
    sync_index_visibility(stored, catalog)
}

/// Drop this node's copy-on-write rows of a clone the materializer finished.
///
/// The flip to `Materialized` with no `cloned_from` is the materializer's last
/// write. Every node applies it, so every node drops its own copy-up and
/// tombstone rows here. The rows go before the collection row: a crash in
/// between re-applies the whole entry on replay, because the persisted row
/// still differs from it.
fn reap_clone_aux_on_materialize(
    stored: &StoredCollection,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    if stored.cloned_from.is_some()
        || stored.clone_status != nodedb_types::CloneStatus::Materialized
    {
        return Ok(());
    }
    let qualified = crate::control::planner::sql_plan_convert::convert::db_qualified(
        stored.database_id,
        &stored.name,
    );
    catalog.delete_all_clone_copyups_for_collection(&qualified)?;
    catalog.delete_all_clone_tombstones_for_collection(&qualified)?;
    catalog.delete_all_kv_clone_tombstones_for_collection(&qualified)?;
    Ok(())
}

/// Align the collection's index records with its own `is_active` state, so a
/// soft-dropped collection hides its indexes and an undropped one brings them
/// back. Indexes are never deleted here — that happens only at purge.
pub(super) fn sync_index_visibility(
    stored: &StoredCollection,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    set_index_visibility(
        stored.database_id.as_u64(),
        stored.tenant_id,
        &stored.name,
        stored.is_active,
        catalog,
    )
}

fn set_index_visibility(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    is_active: bool,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .set_index_records_active_for_collection(database_id, tenant_id, name, is_active)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "index visibility sync for '{name}' \
                     (database {database_id}, tenant {tenant_id}, is_active {is_active})"
                ),
                e,
            )
        })
        .map(|_| ())
}

/// Create-only variant of [`put`]: writes the collection (and its owner row)
/// exactly as `put` does, but only when no collection with the same
/// `(database_id, tenant_id, name)` already exists — a no-op otherwise, so
/// replay/snapshot re-application stays idempotent.
pub fn put_if_absent(stored: &StoredCollection, catalog: &SystemCatalog) -> crate::Result<()> {
    let written = catalog
        .put_collection_if_absent(stored.database_id, stored)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "put_collection_if_absent '{}' (database {}, tenant {})",
                    stored.name,
                    stored.database_id.as_u64(),
                    stored.tenant_id
                ),
                e,
            )
        })?;
    if !written {
        debug!(
            collection = %stored.name,
            tenant = stored.tenant_id,
            "catalog_entry: put_collection_if_absent skipped existing collection"
        );
        return restore_missing_owner(stored, catalog);
    }
    super::owner::put_parent_owner(
        object_type::COLLECTION,
        stored.database_id.as_u64(),
        stored.tenant_id,
        &stored.name,
        &stored.owner,
        catalog,
    )
}

/// Write the owner row of an existing collection that has none. The row and
/// its owner commit separately, so a crash between them leaves the replayed
/// create to finish the pair. The owner comes from the persisted row.
fn restore_missing_owner(stored: &StoredCollection, catalog: &SystemCatalog) -> crate::Result<()> {
    let database = stored.database_id.as_u64();
    if catalog
        .get_owner(
            object_type::COLLECTION,
            database,
            stored.tenant_id,
            &stored.name,
        )?
        .is_some()
    {
        return Ok(());
    }
    let Some(held) = catalog.get_collection(stored.database_id, stored.tenant_id, &stored.name)?
    else {
        return Ok(());
    };
    super::owner::put_parent_owner(
        object_type::COLLECTION,
        database,
        held.tenant_id,
        &held.name,
        &held.owner,
        catalog,
    )
}

/// Persist the fail-closed catalog half of a purge before touching storage.
/// The inactive row survives crashes and blocks a same-name CREATE/UNDROP
/// from crossing an incomplete reclaim.
///
/// Returns whether a row was found and deactivated. `false` is legitimate
/// for the replicated applier, which can lack the row.
pub fn prepare_purge(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<bool> {
    let database_id = DatabaseId::new(database_id);
    let Some(mut stored) = catalog.get_collection(database_id, tenant_id, name)? else {
        return Ok(false);
    };
    stored.is_active = false;
    catalog.put_collection(database_id, &stored).map_err(|e| {
        catalog_err(
            &format!("put_collection '{name}' (database {database_id:?}, tenant {tenant_id})"),
            e,
        )
    })?;
    // Hide the indexes for the window between the fail-closed row write and
    // `finalize_purge`, which removes their records outright.
    set_index_visibility(database_id.as_u64(), tenant_id, name, false, catalog)?;
    Ok(true)
}

/// Remove catalog metadata only after every persistent engine surface has been
/// reclaimed. The primary inactive row is deleted last, so any intermediate
/// failure continues to block same-name lifecycle operations across restart.
pub fn finalize_purge(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let database_id = DatabaseId::new(database_id);
    super::owner::delete_parent_owner(
        object_type::COLLECTION,
        database_id.as_u64(),
        tenant_id,
        name,
        catalog,
    )?;
    catalog.delete_all_surrogates_for_collection(
        nodedb_types::CollectionKey::from_bare(database_id, name),
        nodedb_types::TenantId::new(tenant_id),
    )?;
    // An index cannot outlive the collection it indexes. Its identity rows,
    // its ownership rows, and any engine-side build parameters go with the
    // collection; the Data Plane storage itself is reclaimed by the
    // `UnregisterCollection` half of the purge.
    purge_index_records(database_id.as_u64(), tenant_id, name, catalog)?;
    // Statistics, checkpoints, and a compaction point left behind describe
    // a later collection of the same name.
    catalog.delete_column_stats_for_collection(database_id.as_u64(), tenant_id, name)?;
    catalog.delete_checkpoints_for_collection(database_id.as_u64(), tenant_id, name)?;
    catalog.delete_compaction_point(database_id.as_u64(), tenant_id, name)?;
    // A grant row left behind reloads on the next boot and opens a later
    // collection of the same name.
    catalog.delete_permissions_for_target(
        &crate::control::security::permission::collection_target(
            database_id,
            nodedb_types::TenantId::new(tenant_id),
            name,
        ),
    )?;
    let removed = catalog.delete_collection(database_id, tenant_id, name)?;
    debug!(
        collection = %name,
        tenant = tenant_id,
        removed,
        "catalog_entry: purge_collection finalized"
    );
    Ok(())
}

/// Remove every index record of `name`, along with each index's ownership row,
/// each vector index's durable build parameters, and every embedding-model row
/// the collection carries.
///
/// The model rows are removed by collection, not by index field: `ALTER
/// COLLECTION … SET VECTOR METADATA ON <column>` needs no index, so a column
/// with no index can hold one. A row left behind hands its `dimensions` and
/// `strict_dimensions` enforcement to the next collection of the same name.
fn purge_index_records(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let models = catalog
        .delete_vector_models_for_collection(database_id, tenant_id, name)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "delete_vector_models_for_collection '{name}' \
                     (database {database_id}, tenant {tenant_id})"
                ),
                e,
            )
        })?;
    let records = catalog.list_index_records_for_collection(database_id, tenant_id, name)?;
    for record in &records {
        if record.kind == crate::control::security::catalog::IndexKind::Vector {
            catalog.delete_vector_index_params(
                database_id,
                tenant_id,
                name,
                record.primary_field(),
            )?;
        }
        catalog.delete_owner(
            record.kind.owner_object_type(),
            database_id,
            tenant_id,
            &record.name,
        )?;
        catalog
            .delete_index_record(database_id, tenant_id, &record.name)
            .map_err(|e| {
                catalog_err(
                    &format!(
                        "delete_index_record '{}' (database {database_id:?}, tenant {tenant_id})",
                        record.name
                    ),
                    e,
                )
            })?;
    }
    debug!(
        collection = %name,
        tenant = tenant_id,
        indexes = records.len(),
        vector_models = models,
        "catalog_entry: purge_collection removed index records"
    );
    Ok(())
}

/// Ordering metadata a soft delete records on the collection row, frozen at
/// propose time by `descriptor_stamp::stamp` and carried inside the entry so
/// every replica writes identical values.
pub struct DeactivateStamp {
    pub descriptor_version: u64,
    pub modification_hlc: nodedb_types::Hlc,
}

pub fn deactivate(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    stamp: DeactivateStamp,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let database_id = DatabaseId::new(database_id);
    let existing = catalog
        .get_collection(database_id, tenant_id, name)
        .map_err(|e| {
            catalog_err(
                &format!(
                    "deactivate_collection read of '{name}' \
                     (database {}, tenant {tenant_id})",
                    database_id.as_u64()
                ),
                e,
            )
        })?;
    match existing {
        Some(mut stored) => {
            stored.is_active = false;
            // The drop is itself a descriptor mutation: without its own
            // version and HLC the row keeps the CREATE's metadata, and a
            // replayed CREATE cannot be ordered against it. Version `0` is
            // the pre-stamping sentinel — an unstamped entry carries no
            // ordering information, so the row keeps what it already had
            // rather than being reset behind the CREATE.
            if stamp.descriptor_version != 0 {
                stored.descriptor_version = stamp.descriptor_version;
                stored.modification_hlc = stamp.modification_hlc;
                // Retention (`resolve_retention`) reads `deactivated_at_ns`,
                // not `modification_hlc`, as the drop time — stamp both from
                // the same value so the two never diverge.
                stored.deactivated_at_ns = stamp.modification_hlc.wall_ns;
            }
            catalog.put_collection(database_id, &stored).map_err(|e| {
                catalog_err(
                    &format!(
                        "deactivate_collection write of '{name}' \
                         (database {}, tenant {tenant_id})",
                        database_id.as_u64()
                    ),
                    e,
                )
            })?;
            // Hide the collection's indexes for as long as the collection
            // itself is hidden. They are retained, not dropped: `UNDROP
            // COLLECTION` must restore the collection with its indexes.
            set_index_visibility(database_id.as_u64(), tenant_id, name, false, catalog)?;
        }
        None => {
            debug!(
                collection = %name,
                tenant = tenant_id,
                "catalog_entry: deactivate on missing collection (fresh follower)"
            );
        }
    }
    // Intentionally preserve the `StoredOwner` row on soft-delete: the
    // primary record's `owner` field stays populated, and stripping the
    // owner row breaks `UNDROP COLLECTION`'s ownership restore.
    Ok(())
}

/// Target incarnation fields that an `AdoptDeactivationTime` entry requires to
/// still match at apply time.
pub struct AdoptDeactivationTarget {
    pub incarnation: nodedb_types::Hlc,
    pub descriptor_version: u64,
    pub hlc: nodedb_types::Hlc,
}

/// Set `deactivated_at_ns` on an inactive collection whose timestamp is still `0`
/// only when its committed state still matches the sweeper snapshot.
pub fn adopt_deactivation_time(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    target: AdoptDeactivationTarget,
    deactivated_at_ns: u64,
    catalog: &SystemCatalog,
) -> crate::Result<ApplyOutcome> {
    let db_id = DatabaseId::new(database_id);
    let Some(mut stored) = catalog
        .get_collection(db_id, tenant_id, name)
        .map_err(|e| {
            catalog_err(
                &format!("adopt_deactivation_time read of '{name}' (db {database_id}, tenant {tenant_id})"),
                e,
            )
        })?
    else {
        return Ok(ApplyOutcome::Refused(ApplyRefusal::CatalogConflict {
            detail: format!("collection '{name}' no longer exists"),
        }));
    };

    if !stored.is_active
        && stored.deactivated_at_ns == deactivated_at_ns
        && stored.incarnation == target.incarnation
        && stored.descriptor_version == target.descriptor_version
        && stored.modification_hlc == target.hlc
    {
        return Ok(ApplyOutcome::Unchanged);
    }

    if stored.is_active
        || stored.deactivated_at_ns != 0
        || stored.incarnation != target.incarnation
        || stored.descriptor_version != target.descriptor_version
        || stored.modification_hlc != target.hlc
    {
        return Ok(ApplyOutcome::Refused(ApplyRefusal::CatalogConflict {
            detail: format!("collection '{name}' changed before deactivation adoption applied"),
        }));
    }

    stored.deactivated_at_ns = deactivated_at_ns;
    catalog.put_collection(db_id, &stored).map_err(|e| {
        catalog_err(
            &format!(
                "adopt_deactivation_time write of '{name}' (db {database_id}, tenant {tenant_id})"
            ),
            e,
        )
    })?;
    Ok(ApplyOutcome::Applied)
}

#[cfg(test)]
#[path = "collection_tests.rs"]
mod tests;
