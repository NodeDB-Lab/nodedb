// SPDX-License-Identifier: BUSL-1.1

//! Apply database catalog entries to `SystemCatalog` redb.

use super::outcome::{ApplyOutcome, ApplyRefusal};
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::database::DatabaseWrite;
use crate::control::security::catalog::database_types::{DatabaseDescriptor, ParentCloneRef};
use crate::control::security::catalog::{SystemCatalog, catalog_err};
use nodedb_types::{DatabaseId, Hlc};

#[cfg(test)]
#[path = "database_conflict_tests.rs"]
mod conflict_tests;

/// Apply a `PutDatabase` entry — upsert the descriptor into
/// `_system.databases` and `_system.databases_by_name`.
///
/// Refuses conflicting names held by a different database id with
/// `ApplyOutcome::Refused(ApplyRefusal::CatalogConflict)` so metadata apply
/// never halts or corrupts `_system.databases_by_name`. Idempotent replays
/// return `ApplyOutcome::Unchanged`; same-id updates (`ALTER DATABASE`) apply.
///
/// A `PutDatabase` never moves a mirror's status: the entry was planned against
/// an older read, and `StepMirrorStatus` owns the status. The row's own status
/// survives, whatever the entry carries.
///
/// A name another database holds refuses the entry before it writes, so two
/// databases never share a name. The database's own name, and a rename onto
/// a free name, apply.
///
/// A promoted mirror keeps its cut state. A replica whose data group lags the
/// promotion still decides each held entry from that row.
pub fn put(
    descriptor: &DatabaseDescriptor,
    catalog: &SystemCatalog,
) -> crate::Result<ApplyOutcome> {
    if let Some(refusal) = name_conflict(descriptor, catalog)? {
        return Ok(ApplyOutcome::Refused(refusal));
    }
    let held = catalog.get_database(descriptor.id).map_err(|e| {
        catalog_err(
            &format!("get_database (database {})", descriptor.id.as_u64()),
            e,
        )
    })?;
    let mut descriptor = descriptor.clone();
    if let Some(held) = held
        && let (Some(row), Some(origin)) = (
            held.mirror_origin.as_ref(),
            descriptor.mirror_origin.as_mut(),
        )
    {
        origin.status = row.status.clone();
        descriptor.status = held.status;
    }
    match catalog.try_put_database(&descriptor).map_err(|e| {
        catalog_err(
            &format!(
                "put_database '{}' (database {})",
                descriptor.name,
                descriptor.id.as_u64()
            ),
            e,
        )
    })? {
        DatabaseWrite::Written => Ok(ApplyOutcome::Applied),
        DatabaseWrite::Unchanged => Ok(ApplyOutcome::Unchanged),
        DatabaseWrite::Conflict { detail } => {
            tracing::warn!(
                database = %descriptor.name,
                database_id = descriptor.id.as_u64(),
                %detail,
                "catalog_entry: database entry refused at log position"
            );
            Ok(ApplyOutcome::Refused(ApplyRefusal::CatalogConflict {
                detail,
            }))
        }
    }
}

/// The refusal for `descriptor` when a database other than its own holds its
/// name, else `None`.
fn name_conflict(
    descriptor: &DatabaseDescriptor,
    catalog: &SystemCatalog,
) -> crate::Result<Option<ApplyRefusal>> {
    let holder = catalog
        .get_database_id_by_name(&descriptor.name)
        .map_err(|e| catalog_err(&format!("get_database_id_by_name '{}'", descriptor.name), e))?;
    let Some(holder) = holder.filter(|holder| *holder != descriptor.id) else {
        return Ok(None);
    };
    let detail = format!(
        "database '{}' already exists (database {}), so database {} cannot take the name",
        descriptor.name,
        holder.as_u64(),
        descriptor.id.as_u64()
    );
    tracing::warn!(
        database = %descriptor.name,
        database_id = descriptor.id.as_u64(),
        holder = holder.as_u64(),
        "catalog_entry: database entry refused at log position"
    );
    Ok(Some(ApplyRefusal::CatalogConflict { detail }))
}

/// Apply a `DeleteDatabase` entry — remove the descriptor, its
/// reverse-lookup row, the quota rows of the dropped scope, its mirror cut
/// state, its mirror Calvin positions, and its collection purge log.
pub fn delete(db_id: u64, catalog: &SystemCatalog) -> crate::Result<()> {
    let id = DatabaseId::new(db_id);
    catalog
        .delete_database(id)
        .map_err(|e| catalog_err(&format!("delete_database (database {db_id})"), e))?;
    catalog
        .delete_mirror_cut_state(id)
        .map_err(|e| catalog_err(&format!("delete_mirror_cut_state (database {db_id})"), e))?;
    catalog
        .delete_mirror_calvin_applied(db_id)
        .map_err(|e| catalog_err(&format!("delete mirror calvin (database {db_id})"), e))?;
    catalog
        .mark_mirror_pins_source_dropped(db_id)
        .map_err(|e| catalog_err(&format!("stop mirror pins (database {db_id})"), e))?;
    // No sync client binds the dropped database again, so its purge log has
    // no reader.
    catalog
        .delete_collection_purge_log(db_id)
        .map_err(|e| catalog_err(&format!("delete purge log (database {db_id})"), e))?;
    // A stale quota row keeps consuming the sum-of-quotas ceiling.
    super::quota::purge_database_scope(db_id, catalog)
}

/// Apply a `PutDatabaseGrant` entry.
pub fn put_grant(
    db_id: u64,
    user_id: u64,
    privilege: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .put_database_grant(DatabaseId::new(db_id), user_id, privilege)
        .map_err(|e| {
            catalog_err(
                &format!("put_database_grant '{privilege}' (database {db_id}, user {user_id})"),
                e,
            )
        })
}

/// Apply a `CloneDatabase` entry — write the target descriptor, update the
/// clone lineage table, and stamp every source collection into the target
/// database with `cloned_from` set so the SQL planner can resolve queries
/// against the clone without a source-side lookup at plan time.
///
/// Every step raises on failure: a half-stamped clone answers queries this
/// node's peers answer differently.
///
/// The lineage edge is written last. `descriptor_validate` reads it as the
/// mark of a completed clone, so a replay after an interrupted apply re-runs
/// the whole clone.
///
/// Every shadow takes `incarnation`, the fresh one the proposer stamped.
///
/// A target name another database holds refuses the entry before it writes:
/// no descriptor, no shadow, and no lineage edge.
pub fn clone_apply(
    target_descriptor: &DatabaseDescriptor,
    source_db_id: u64,
    incarnation: Hlc,
    catalog: &SystemCatalog,
) -> crate::Result<ApplyOutcome> {
    if let Some(refusal) = name_conflict(target_descriptor, catalog)? {
        return Ok(ApplyOutcome::Refused(refusal));
    }
    if incarnation == Hlc::ZERO {
        return Err(crate::Error::Internal {
            detail: format!(
                "clone_database '{}' (database {}) carries no shadow incarnation; \
                 the proposer stamps every clone entry",
                target_descriptor.name,
                target_descriptor.id.as_u64()
            ),
        });
    }
    let child = target_descriptor.id;
    let source = DatabaseId::new(source_db_id);
    catalog.put_database(target_descriptor).map_err(|e| {
        catalog_err(
            &format!(
                "clone_database descriptor write of '{}' (database {})",
                target_descriptor.name,
                child.as_u64()
            ),
            e,
        )
    })?;
    if let Some(parent_clone) = &target_descriptor.parent_clone {
        stamp_shadows(
            target_descriptor,
            parent_clone,
            source,
            incarnation,
            catalog,
        )?;
    }
    catalog.add_clone_child(source, child).map_err(|e| {
        catalog_err(
            &format!(
                "clone_database lineage edge (source {source_db_id}, child {})",
                child.as_u64()
            ),
            e,
        )
    })?;
    Ok(ApplyOutcome::Applied)
}

/// Write a shadow descriptor for every active source collection into the
/// child, then copy the source's other database-scoped catalog rows.
fn stamp_shadows(
    target_descriptor: &DatabaseDescriptor,
    parent_clone: &ParentCloneRef,
    source: DatabaseId,
    incarnation: Hlc,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let child = target_descriptor.id;
    let source_db_id = source.as_u64();
    let as_of_lsn = nodedb_types::Lsn::new(parent_clone.as_of_lsn);
    let clone_created_at = nodedb_types::Lsn::new(target_descriptor.created_at_lsn);
    let kv_surrogate_ceiling = parent_clone.kv_surrogate_ceiling;

    // Enumerate every active collection in the source database and write a
    // shadow descriptor into the target database so the SQL planner can
    // resolve collection names without knowing about clone indirection.
    //
    // Each shadow collection carries `cloned_from` pointing back to the
    // source, so the read/write planner applies CoW delegation at dispatch
    // time. The engines never see this field.
    //
    // We enumerate all tenants visible in the source by walking every
    // collection row under the source database_id. The tenant_id is encoded
    // in the inner key prefix, so we collect it from the row itself.
    let source_colls = catalog.load_all_collections(source).map_err(|e| {
        catalog_err(
            &format!("clone_database enumeration of source database {source_db_id}"),
            e,
        )
    })?;

    for mut coll in source_colls.into_iter().filter(|c| c.is_active) {
        coll.database_id = child;
        coll.cloned_from = Some(nodedb_types::CloneOrigin {
            source_database: source,
            source_collection: coll.name.clone(),
            as_of_lsn,
            clone_created_at,
            kv_surrogate_ceiling,
        });
        coll.clone_status = nodedb_types::CloneStatus::Shadowed;
        // A shadow is a new collection under a new key: its first version, and
        // an incarnation of its own, identical on every replica.
        coll.descriptor_version = 1;
        coll.incarnation = incarnation;
        coll.modification_hlc = incarnation;
        catalog.put_collection(child, &coll).map_err(|e| {
            catalog_err(
                &format!(
                    "clone_database shadow stamp of '{}' into database {}",
                    coll.name,
                    child.as_u64()
                ),
                e,
            )
        })?;
        super::owner::put_parent_owner(
            object_type::COLLECTION,
            child.as_u64(),
            coll.tenant_id,
            &coll.name,
            &coll.owner,
            catalog,
        )?;
    }

    // The shadow descriptors resolve the names. The rest of the source's
    // database-scoped catalog rows make the clone answer like the source.
    crate::control::clone::copy_database_metadata(catalog, source, child)
}

/// Apply a `DeleteDatabaseGrant` entry.
pub fn delete_grant(
    db_id: u64,
    user_id: u64,
    privilege: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_database_grant(DatabaseId::new(db_id), user_id, privilege)
        .map_err(|e| {
            catalog_err(
                &format!("delete_database_grant '{privilege}' (database {db_id}, user {user_id})"),
                e,
            )
        })
}
