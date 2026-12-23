// SPDX-License-Identifier: BUSL-1.1

//! Which stored row a catalog entry writes or deletes.

use super::row_key::{Incarnation, RowKey};
use crate::control::catalog_entry::CatalogEntry;

/// What one entry does to a row that [`RowKey`] names.
enum TouchedRow<'a> {
    /// The entry leaves the row behind, at this incarnation.
    Written(RowKey<'a>, Incarnation),
    /// The entry removes the row.
    Deleted(RowKey<'a>),
    /// No [`RowKey`] names the object. An existence check inside a block sees
    /// its committed state only.
    Unkeyed,
}

/// Classify `entry`. The match lists every entry, so a new one is placed here
/// before it compiles.
fn touched_row(entry: &CatalogEntry) -> TouchedRow<'_> {
    match entry {
        CatalogEntry::PutCollection(row) | CatalogEntry::PutCollectionIfAbsent(row) => {
            TouchedRow::Written(
                RowKey::Collection(row.database_id.as_u64(), row.tenant_id, &row.name),
                Incarnation::versioned(row.descriptor_version, row.modification_hlc),
            )
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            descriptor_version,
            modification_hlc,
        } => TouchedRow::Written(
            RowKey::Collection(*database_id, *tenant_id, name),
            Incarnation::versioned(*descriptor_version, *modification_hlc),
        ),
        CatalogEntry::PutSequence(row) => TouchedRow::Written(
            RowKey::Sequence(row.database_id, row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutTrigger(row) => TouchedRow::Written(
            RowKey::Trigger(row.database_id.as_u64(), row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutFunction(row) => TouchedRow::Written(
            RowKey::Function(row.database_id.as_u64(), row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutProcedure(row) => TouchedRow::Written(
            RowKey::Procedure(row.database_id.as_u64(), row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutMaterializedView(row) => TouchedRow::Written(
            RowKey::MaterializedView(row.database_id, row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutContinuousAggregate(row) => TouchedRow::Written(
            RowKey::ContinuousAggregate(row.database_id, row.tenant_id, &row.name),
            Incarnation::versioned(row.descriptor_version, row.modification_hlc),
        ),
        CatalogEntry::PutSynonymGroup(row) => TouchedRow::Written(
            RowKey::SynonymGroup(row.database_id, row.tenant_id, &row.name),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::CreateTopicIfAbsent(row) => TouchedRow::Written(
            RowKey::Topic(row.database_id.as_u64(), row.tenant_id, &row.name),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::PutVectorIndexParams(row) => TouchedRow::Written(
            RowKey::VectorIndexParams(
                row.database_id,
                row.tenant_id,
                &row.collection,
                &row.field_name,
            ),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::PutChangeStream(row) => TouchedRow::Written(
            RowKey::ChangeStream(row.database_id.as_u64(), row.tenant_id, &row.name),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::PutConsumerGroupIfAbsent(row) => TouchedRow::Written(
            RowKey::ConsumerGroup(
                row.database_id.as_u64(),
                row.tenant_id,
                &row.stream_name,
                &row.name,
            ),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::PutArray(row) => TouchedRow::Written(
            RowKey::Array(
                row.array_id.database_id.as_u64(),
                row.array_id.tenant_id.as_u64(),
                &row.name,
            ),
            Incarnation::unversioned(row.modification_hlc),
        ),
        CatalogEntry::PurgeCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Collection(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteSequence {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Sequence(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteTrigger {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Trigger(database_id.as_u64(), *tenant_id, name)),
        CatalogEntry::DeleteFunction {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Function(database_id.as_u64(), *tenant_id, name)),
        CatalogEntry::DeleteProcedure {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Procedure(database_id.as_u64(), *tenant_id, name)),
        CatalogEntry::DeleteMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::MaterializedView(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteContinuousAggregate {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::ContinuousAggregate(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteSynonymGroup {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::SynonymGroup(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteTopicWithConsumerGroups {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Topic(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteVectorIndexParams {
            database_id,
            tenant_id,
            collection,
            field_name,
            ..
        } => TouchedRow::Deleted(RowKey::VectorIndexParams(
            *database_id,
            *tenant_id,
            collection,
            field_name,
        )),
        CatalogEntry::DeleteChangeStream {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::ChangeStream(*database_id, *tenant_id, name)),
        CatalogEntry::DeleteConsumerGroup {
            database_id,
            tenant_id,
            stream_name,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::ConsumerGroup(
            *database_id,
            *tenant_id,
            stream_name,
            name,
        )),
        CatalogEntry::DeleteArray {
            database_id,
            tenant_id,
            name,
            ..
        } => TouchedRow::Deleted(RowKey::Array(*database_id, *tenant_id, name)),
        CatalogEntry::PutRlsPolicy(row) => TouchedRow::Written(
            RowKey::RlsPolicy(row.tenant_id, &row.collection, &row.name),
            Incarnation::CLOCKLESS,
        ),
        CatalogEntry::DeleteRlsPolicy {
            tenant_id,
            collection,
            name,
        } => TouchedRow::Deleted(RowKey::RlsPolicy(*tenant_id, collection, name)),
        CatalogEntry::PutRedactionPolicy(row) => TouchedRow::Written(
            RowKey::RedactionPolicy(row.tenant_id, &row.collection, &row.for_role),
            Incarnation::CLOCKLESS,
        ),
        CatalogEntry::DeleteRedactionPolicy {
            tenant_id,
            collection,
            for_role,
        } => TouchedRow::Deleted(RowKey::RedactionPolicy(*tenant_id, collection, for_role)),
        CatalogEntry::PutSchedule(row) => TouchedRow::Written(
            RowKey::Schedule(row.database_id, row.tenant_id, &row.name),
            Incarnation::CLOCKLESS,
        ),
        CatalogEntry::DeleteSchedule {
            database_id,
            tenant_id,
            name,
        } => TouchedRow::Deleted(RowKey::Schedule(database_id.as_u64(), *tenant_id, name)),
        CatalogEntry::PutAlertRule(row) => TouchedRow::Written(
            RowKey::AlertRule(row.database_id, row.tenant_id, &row.name),
            Incarnation::CLOCKLESS,
        ),
        CatalogEntry::DeleteAlertRule {
            database_id,
            tenant_id,
            name,
        } => TouchedRow::Deleted(RowKey::AlertRule(*database_id, *tenant_id, name)),
        // The definition alone does not restore a streaming view: dropping it
        // discards the aggregate state it holds in memory.
        CatalogEntry::PutStreamingMaterializedView(_)
        | CatalogEntry::DeleteStreamingMaterializedView { .. } => TouchedRow::Unkeyed,
        CatalogEntry::PutSequenceState(_)
        | CatalogEntry::ReserveSequenceRange { .. }
        | CatalogEntry::PutCustomType(_)
        | CatalogEntry::DeleteCustomType { .. }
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
        | CatalogEntry::PutPermission(_)
        | CatalogEntry::DeletePermission { .. }
        | CatalogEntry::PutDatabase(_)
        | CatalogEntry::DeleteDatabase { .. }
        | CatalogEntry::PutDatabaseGrant { .. }
        | CatalogEntry::DeleteDatabaseGrant { .. }
        | CatalogEntry::PutIndexRecord(_)
        | CatalogEntry::DeleteIndexRecord { .. }
        | CatalogEntry::PutOwner(_)
        | CatalogEntry::DeleteOwner { .. }
        | CatalogEntry::MoveTenantCutover { .. }
        | CatalogEntry::PutOidcProvider(_)
        | CatalogEntry::DeleteOidcProvider { .. }
        | CatalogEntry::RecordWalTombstone { .. }
        | CatalogEntry::PruneCollectionPurgeLog { .. }
        | CatalogEntry::CloneDatabase { .. }
        | CatalogEntry::PutScopeGrant(_)
        | CatalogEntry::DeleteScopeGrant { .. }
        | CatalogEntry::PutDatabaseQuota { .. }
        | CatalogEntry::DeleteDatabaseQuota { .. }
        | CatalogEntry::PutTenantQuota { .. }
        | CatalogEntry::DeleteTenantQuota { .. }
        | CatalogEntry::PutScopeQuota(_)
        | CatalogEntry::DeleteScopeQuota { .. }
        | CatalogEntry::PutRetentionPolicy(_)
        | CatalogEntry::DeleteRetentionPolicy { .. }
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
        | CatalogEntry::RebootstrapMirror { .. }
        | CatalogEntry::AdoptDeactivationTime { .. }
        | CatalogEntry::PutEmergencyLockdown { .. }
        | CatalogEntry::ClearEmergencyLockdown
        | CatalogEntry::PutRecoveryKey { .. }
        | CatalogEntry::PutBlacklistEntry { .. }
        | CatalogEntry::DeleteBlacklistEntry { .. }
        | CatalogEntry::ClearRecoveryKey
        | CatalogEntry::PutPushProvider(_)
        | CatalogEntry::DeletePushProvider { .. } => TouchedRow::Unkeyed,
    }
}

/// The row a delete removes. `None` for every other entry.
pub fn delete_key(entry: &CatalogEntry) -> Option<RowKey<'_>> {
    match touched_row(entry) {
        TouchedRow::Deleted(key) => Some(key),
        TouchedRow::Written(..) | TouchedRow::Unkeyed => None,
    }
}

/// The row a put, create, or soft delete leaves behind, and its incarnation.
pub fn written_row(entry: &CatalogEntry) -> Option<(RowKey<'_>, Incarnation)> {
    match touched_row(entry) {
        TouchedRow::Written(key, incarnation) => Some((key, incarnation)),
        TouchedRow::Deleted(_) | TouchedRow::Unkeyed => None,
    }
}

/// What the last of a run of entries did to one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowChange {
    /// The row exists, at this incarnation.
    Written(Incarnation),
    /// The row is absent.
    Deleted,
}

/// The last change `entries` make to `key`'s row, `None` when they leave it
/// alone.
pub fn last_change<'a>(
    entries: impl IntoIterator<Item = &'a CatalogEntry, IntoIter: DoubleEndedIterator>,
    key: &RowKey<'_>,
) -> Option<RowChange> {
    entries.into_iter().rev().find_map(|entry| {
        if let Some((written, incarnation)) = written_row(entry)
            && written == *key
        {
            return Some(RowChange::Written(incarnation));
        }
        (delete_key(entry).as_ref() == Some(key)).then_some(RowChange::Deleted)
    })
}

#[cfg(test)]
#[path = "touched_tests.rs"]
mod tests;
