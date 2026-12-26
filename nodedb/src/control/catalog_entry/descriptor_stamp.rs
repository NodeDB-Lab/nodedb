// SPDX-License-Identifier: BUSL-1.1

//! Descriptor versioning stamp helpers.
//!
//! The metadata commit applier calls this right before writing any `Put*`
//! `CatalogEntry` to `SystemCatalog` redb. It reads the prior persisted
//! record, sets `descriptor_version` to prior + 1 (or `1` on create), and
//! stamps `modification_hlc` from the node-local [`HlcClock`].
//!
//! The stamp is a pure function of prior state, clock, and entry, with no side
//! effect beyond advancing the local HLC. Safe on every node's apply path.
//!
//! Every prior read is committed-only. Deriving a version from the
//! transaction's own uncommitted DDL overlay stamps one descriptor twice.
//!
//! Every proposer stamps. There is no unstamped compat path.
//!
//! Variants without descriptor fields pass through unchanged: `PutUser`,
//! `PutRole`, `PutPermission`, `PutOwner`, `PutTenant`, `PutApiKey`,
//! `PutAuthUser`, `PutRlsPolicy`, `PutSchedule`, `PutSequenceState`, and
//! every unfenced `Delete*` variant.
//! `DeactivateCollection` does carry them: a soft delete rewrites the row, so it
//! consumes a version like any other mutation.
//!
//! A fenced delete (`PurgeCollection` and the `Delete*` of every stored type
//! with an incarnation clock) freezes the target row's incarnation instead.
//! `PutSynonymGroup`, `PutVectorIndexParams`, `CreateTopicIfAbsent`,
//! `PutChangeStream`, `PutConsumerGroupIfAbsent`, and `PutArray` stamp only
//! `modification_hlc`. See
//! [`super::incarnation`].
//! `CloneDatabase` stamps the fresh incarnation its shadow collections take.
//! The match is exhaustive on [`CatalogEntry`], so a new variant is a compile
//! error here. Deciding whether it needs a stamp is deliberate.

use nodedb_types::{Hlc, HlcClock};

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};

/// Derive `(descriptor_version, modification_hlc)` for a collection mutation
/// from its prior committed row. A soft delete advances the same metadata.
fn next_collection_stamp(
    prior: Option<&StoredCollection>,
    clock: &HlcClock,
    hlc: Hlc,
) -> (u64, Hlc) {
    let hlc = super::incarnation::stamp::after(prior.map(|c| c.modification_hlc), clock, hlc);
    let prior_descriptor = prior.map(|c| c.descriptor_version).unwrap_or(0);
    (prior_descriptor.saturating_add(1), hlc)
}

/// Read the prior persisted descriptor, assign `descriptor_version = prior + 1`
/// (or `1` on create), stamp `modification_hlc = clock.now()`, return the entry.
///
/// A failed catalog read fails the stamp: a guessed prior emits a
/// version-1 put or an unfenced delete. Version `0` is never emitted.
pub fn stamp(
    entry: CatalogEntry,
    clock: &HlcClock,
    catalog: &SystemCatalog,
) -> crate::Result<CatalogEntry> {
    let mut hlc = clock.now();
    Ok(match entry {
        CatalogEntry::PutCollection(mut stored) => {
            let prior = catalog.get_committed_collection(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let (descriptor_version, stamped_hlc) =
                next_collection_stamp(prior.as_ref(), clock, hlc);
            stored.descriptor_version = descriptor_version;
            hlc = stamped_hlc;
            // Constraint version bumps ONLY when the derived set changes, so an
            // unrelated ALTER never advances the apply-time fence key nor rejects
            // in-flight CRDT deltas. Set comparison is exact and order-stable.
            let prior_constraint_version =
                prior.as_ref().map(|c| c.constraint_version).unwrap_or(0);
            let prior_set = prior
                .as_ref()
                .map(crate::control::security::catalog::collection_constraints)
                .unwrap_or_default();
            let new_set = crate::control::security::catalog::collection_constraints(&stored);
            stored.constraint_version = if new_set != prior_set {
                prior_constraint_version.saturating_add(1)
            } else {
                prior_constraint_version
            };
            stored.modification_hlc = hlc;
            stored.incarnation = super::incarnation::stamp::collection_incarnation(
                stored.incarnation,
                prior.as_ref(),
                hlc,
            );
            CatalogEntry::PutCollection(stored)
        }
        CatalogEntry::PutCollectionIfAbsent(mut stored) => {
            let prior = catalog.get_committed_collection(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            // Existing is a semantic no-op: freeze the exact persisted record, so
            // replay stays payload-identical and later batch entries see the prior.
            if let Some(prior) = prior {
                return Ok(CatalogEntry::PutCollectionIfAbsent(Box::new(prior)));
            }
            stored.descriptor_version = 1;
            let new_set = crate::control::security::catalog::collection_constraints(&stored);
            stored.constraint_version = u64::from(!new_set.is_empty());
            stored.modification_hlc = hlc;
            stored.incarnation =
                super::incarnation::stamp::collection_incarnation(stored.incarnation, None, hlc);
            CatalogEntry::PutCollectionIfAbsent(stored)
        }
        CatalogEntry::PutMaterializedView(mut stored) => {
            let prior_row = catalog.get_committed_materialized_view(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutMaterializedView(stored)
        }
        CatalogEntry::PutFunction(mut stored) => {
            let prior_row = catalog.get_committed_function_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutFunction(stored)
        }
        CatalogEntry::PutProcedure(mut stored) => {
            let prior_row = catalog.get_committed_procedure_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutProcedure(stored)
        }
        CatalogEntry::PutTrigger(mut stored) => {
            let prior_row = catalog.get_committed_trigger_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutTrigger(stored)
        }
        CatalogEntry::PutSequence(mut stored) => {
            let prior_row =
                catalog.get_sequence(stored.database_id, stored.tenant_id, &stored.name)?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutSequence(stored)
        }
        CatalogEntry::PutContinuousAggregate(mut stored) => {
            let prior_row = catalog.get_continuous_aggregate(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?;
            let prior = prior_row.as_ref().map_or(0, |row| row.descriptor_version);
            stored.descriptor_version = prior.saturating_add(1);
            stored.modification_hlc = super::incarnation::stamp::after(
                prior_row.map(|row| row.modification_hlc),
                clock,
                hlc,
            );
            CatalogEntry::PutContinuousAggregate(stored)
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            // A soft delete rewrites the row, advancing the same ordering
            // metadata a `PutCollection` does.
            let prior = catalog.get_committed_collection(
                crate::types::DatabaseId::new(database_id),
                tenant_id,
                &name,
            )?;
            let (descriptor_version, stamped_hlc) =
                next_collection_stamp(prior.as_ref(), clock, hlc);
            CatalogEntry::DeactivateCollection {
                database_id,
                tenant_id,
                name,
                descriptor_version,
                modification_hlc: stamped_hlc,
            }
        }
        entry @ CatalogEntry::CloneDatabase { .. } => {
            super::incarnation::stamp::stamp_clone(entry, hlc)
        }
        CatalogEntry::RebootstrapMirror {
            database_id,
            entries,
        } => CatalogEntry::RebootstrapMirror {
            database_id,
            entries: stamp_batch(entries, clock, catalog)?,
        },
        entry @ (CatalogEntry::PurgeCollection { .. }
        | CatalogEntry::DeleteSequence { .. }
        | CatalogEntry::DeleteTrigger { .. }
        | CatalogEntry::DeleteFunction { .. }
        | CatalogEntry::DeleteProcedure { .. }
        | CatalogEntry::DeleteMaterializedView { .. }
        | CatalogEntry::DeleteContinuousAggregate { .. }
        | CatalogEntry::DeleteSynonymGroup { .. }
        | CatalogEntry::DeleteTopicWithConsumerGroups { .. }
        | CatalogEntry::DeleteVectorIndexParams { .. }
        | CatalogEntry::DeleteChangeStream { .. }
        | CatalogEntry::DeleteConsumerGroup { .. }
        | CatalogEntry::DeleteArray { .. }) => {
            super::incarnation::stamp::stamp_delete(entry, catalog)?
        }
        entry @ (CatalogEntry::PutSynonymGroup(_)
        | CatalogEntry::PutVectorIndexParams(_)
        | CatalogEntry::CreateTopicIfAbsent(_)
        | CatalogEntry::PutChangeStream(_)
        | CatalogEntry::PutConsumerGroupIfAbsent(_)
        | CatalogEntry::PutArray(_)) => {
            super::incarnation::stamp::stamp_put(entry, clock, catalog, hlc)?
        }
        // Variants without descriptor versioning pass through unchanged.
        entry @ (CatalogEntry::PutStreamingMaterializedView(_)
        | CatalogEntry::DeleteStreamingMaterializedView { .. }
        | CatalogEntry::PutSequenceState(_)
        | CatalogEntry::ReserveSequenceRange { .. }
        | CatalogEntry::PutSchedule(_)
        | CatalogEntry::DeleteSchedule { .. }
        | CatalogEntry::PutUser(_)
        | CatalogEntry::DropUser { .. }
        | CatalogEntry::PutRole(_)
        | CatalogEntry::DeleteRole { .. }
        | CatalogEntry::PutApiKey(_)
        | CatalogEntry::RevokeApiKey { .. }
        | CatalogEntry::PutAuthUser(_)
        | CatalogEntry::DeleteAuthUser { .. }
        | CatalogEntry::PutTenant(_)
        | CatalogEntry::PutTenantWithAdmin { .. }
        | CatalogEntry::DeleteTenant { .. }
        | CatalogEntry::PutRlsPolicy(_)
        | CatalogEntry::DeleteRlsPolicy { .. }
        | CatalogEntry::PutRedactionPolicy(_)
        | CatalogEntry::DeleteRedactionPolicy { .. }
        | CatalogEntry::PutPermission(_)
        | CatalogEntry::DeletePermission { .. }
        | CatalogEntry::PutScopeGrant(_)
        | CatalogEntry::DeleteScopeGrant { .. }
        | CatalogEntry::PutIndexRecord(_)
        | CatalogEntry::DeleteIndexRecord { .. }
        | CatalogEntry::PutOwner(_)
        | CatalogEntry::DeleteOwner { .. }
        | CatalogEntry::PutCustomType(_)
        | CatalogEntry::DeleteCustomType { .. }
        | CatalogEntry::PutDatabase(_)
        | CatalogEntry::DeleteDatabase { .. }
        | CatalogEntry::PutDatabaseGrant { .. }
        | CatalogEntry::DeleteDatabaseGrant { .. }
        | CatalogEntry::PutOidcProvider(_)
        | CatalogEntry::DeleteOidcProvider { .. }
        | CatalogEntry::RecordWalTombstone { .. }
        | CatalogEntry::PruneCollectionPurgeLog { .. }
        | CatalogEntry::PutDatabaseQuota { .. }
        | CatalogEntry::DeleteDatabaseQuota { .. }
        | CatalogEntry::PutTenantQuota { .. }
        | CatalogEntry::DeleteTenantQuota { .. }
        | CatalogEntry::PutEmergencyLockdown { .. }
        | CatalogEntry::ClearEmergencyLockdown
        | CatalogEntry::PutRecoveryKey { .. }
        | CatalogEntry::ClearRecoveryKey
        | CatalogEntry::PutBlacklistEntry { .. }
        | CatalogEntry::DeleteBlacklistEntry { .. }
        | CatalogEntry::PutScopeQuota(_)
        | CatalogEntry::DeleteScopeQuota { .. }
        | CatalogEntry::PutRetentionPolicy(_)
        | CatalogEntry::DeleteRetentionPolicy { .. }
        | CatalogEntry::PutAlertRule(_)
        | CatalogEntry::DeleteAlertRule { .. }
        | CatalogEntry::PutCheckpoint(_)
        | CatalogEntry::DeleteCheckpoint { .. }
        | CatalogEntry::CompactHistory { .. }
        | CatalogEntry::PutVectorModel(_)
        | CatalogEntry::DeleteVectorModel { .. }
        | CatalogEntry::PutColumnStats(_)
        | CatalogEntry::PutCloneCopyup { .. }
        | CatalogEntry::PutCloneTombstone { .. }
        | CatalogEntry::PutKvCloneTombstone { .. }
        | CatalogEntry::PutCloneSourceDrain(_)
        | CatalogEntry::DeleteCloneSourceDrain { .. }
        | CatalogEntry::MoveTenantCutover { .. }
        | CatalogEntry::CommitConsumerOffsets(_)
        | CatalogEntry::PutBackupScheduleMark(_)
        | CatalogEntry::PutMirrorCutState { .. }
        | CatalogEntry::StepMirrorStatus { .. }
        | CatalogEntry::ClaimMirrorDatabase(_)
        | CatalogEntry::PutMirrorPin(_)
        | CatalogEntry::DeleteMirrorPin { .. }
        | CatalogEntry::PutSpatialRefSys(_)
        | CatalogEntry::DropSpatialRefSys { .. }
        | CatalogEntry::PutCredential(_)
        | CatalogEntry::DropCredential { .. }
        | CatalogEntry::PutPushProvider(_)
        | CatalogEntry::DeletePushProvider { .. }
        | CatalogEntry::AdoptDeactivationTime { .. }) => entry,
    })
}

use super::descriptor_stamp_batch::{advance_after, same_descriptor};

/// Stamp a transactional DDL batch in statement order. Persisted catalog state
/// seeds each descriptor's first mutation, a prior batch mutation the next.
pub fn stamp_batch(
    entries: Vec<CatalogEntry>,
    clock: &HlcClock,
    catalog: &SystemCatalog,
) -> crate::Result<Vec<CatalogEntry>> {
    let mut stamped_entries = Vec::with_capacity(entries.len());
    for entry in entries {
        if super::incarnation::stamp::deleted_in_batch(&stamped_entries, &entry) {
            stamped_entries.push(super::incarnation::stamp::stamp_recreate(
                entry, clock, catalog,
            )?);
            continue;
        }
        let mut stamped = stamp(entry, clock, catalog)?;
        if let Some(prior) = stamped_entries
            .iter()
            .rev()
            .find(|prior| same_descriptor(prior, &stamped))
        {
            stamped = advance_after(prior, stamped);
        }
        let stamped = super::incarnation::stamp::retarget_in_batch(&stamped_entries, stamped);
        stamped_entries.push(stamped);
    }
    Ok(stamped_entries)
}

#[cfg(test)]
#[path = "descriptor_stamp_tests.rs"]
mod tests;
