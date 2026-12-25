// SPDX-License-Identifier: BUSL-1.1

//! The committed row an entry replaces, in the shape that restores it.

use crate::control::catalog_entry::incarnation::target::delete_key;
use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::planner::wasm::store::attach_module;
use crate::control::security::catalog::SystemCatalog;
use crate::types::DatabaseId;

/// The committed prior value for `entry`, encoded in its `CatalogDdl` shape.
/// Returns `None` when no committed row exists beforehand, and for a kind no
/// image is captured for. The match lists every entry, so a new one is placed
/// here before it compiles.
pub(in crate::control::server::shared::session) fn committed_before_image(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<Option<Vec<u8>>> {
    let prior = match entry {
        CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) => {
            catalog
                .get_committed_collection(stored.database_id, stored.tenant_id, &stored.name)?
                .map(|prior| CatalogEntry::PutCollection(Box::new(prior)))
        }
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_collection(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutCollection(Box::new(prior))),
        CatalogEntry::PutMaterializedView(stored) => catalog
            .get_committed_materialized_view(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutMaterializedView(Box::new(prior))),
        CatalogEntry::DeleteMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_materialized_view(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutMaterializedView(Box::new(prior))),
        CatalogEntry::PutFunction(stored) => {
            function_image(catalog, stored.database_id, stored.tenant_id, &stored.name)?
        }
        CatalogEntry::DeleteFunction {
            database_id,
            tenant_id,
            name,
            ..
        } => function_image(catalog, *database_id, *tenant_id, name)?,
        CatalogEntry::PutProcedure(stored) => catalog
            .get_committed_procedure_in_database(
                stored.database_id,
                stored.tenant_id,
                &stored.name,
            )?
            .map(|prior| CatalogEntry::PutProcedure(Box::new(prior))),
        CatalogEntry::DeleteProcedure {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_procedure_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutProcedure(Box::new(prior))),
        CatalogEntry::PutTrigger(stored) => catalog
            .get_committed_trigger_in_database(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutTrigger(Box::new(prior))),
        CatalogEntry::DeleteTrigger {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_trigger_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutTrigger(Box::new(prior))),
        CatalogEntry::PutSequence(stored) => catalog
            .get_sequence(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutSequence(Box::new(prior))),
        CatalogEntry::DeleteSequence {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_sequence(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutSequence(Box::new(prior))),
        CatalogEntry::PutContinuousAggregate(stored) => catalog
            .get_continuous_aggregate(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutContinuousAggregate(Box::new(prior))),
        CatalogEntry::DeleteContinuousAggregate {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_continuous_aggregate(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutContinuousAggregate(Box::new(prior))),
        CatalogEntry::PutIndexRecord(stored) => catalog
            .get_committed_index_record(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutIndexRecord(Box::new(prior))),
        CatalogEntry::DeleteIndexRecord {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_index_record(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutIndexRecord(Box::new(prior))),
        CatalogEntry::PutOwner(stored) => catalog
            .get_owner(
                &stored.object_type,
                stored.database_id,
                stored.tenant_id,
                &stored.object_name,
            )?
            .map(|prior| CatalogEntry::PutOwner(Box::new(prior))),
        CatalogEntry::DeleteOwner {
            object_type,
            database_id,
            tenant_id,
            object_name,
        } => catalog
            .get_owner(object_type, *database_id, *tenant_id, object_name)?
            .map(|prior| CatalogEntry::PutOwner(Box::new(prior))),
        CatalogEntry::PutRetentionPolicy(def) => catalog
            .get_retention_policy(def.database_id, def.tenant_id, &def.name)?
            .map(|prior| CatalogEntry::PutRetentionPolicy(Box::new(prior))),
        CatalogEntry::DeleteRetentionPolicy {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_retention_policy(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutRetentionPolicy(Box::new(prior))),
        CatalogEntry::PutVectorIndexParams(stored) => catalog
            .get_committed_vector_index_params(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
                &stored.field_name,
            )?
            .map(|prior| CatalogEntry::PutVectorIndexParams(Box::new(prior))),
        CatalogEntry::DeleteVectorIndexParams {
            database_id,
            tenant_id,
            collection,
            field_name,
            ..
        } => catalog
            .get_committed_vector_index_params(*database_id, *tenant_id, collection, field_name)?
            .map(|prior| CatalogEntry::PutVectorIndexParams(Box::new(prior))),
        CatalogEntry::PutVectorModel(stored) => catalog
            .get_vector_model(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
                &stored.column,
            )?
            .map(|prior| CatalogEntry::PutVectorModel(Box::new(prior))),
        CatalogEntry::DeleteVectorModel {
            database_id,
            tenant_id,
            collection,
            column,
        } => catalog
            .get_vector_model(*database_id, *tenant_id, collection, column)?
            .map(|prior| CatalogEntry::PutVectorModel(Box::new(prior))),
        CatalogEntry::PutRlsPolicy(stored) => catalog
            .get_rls_policy(stored.tenant_id, &stored.collection, &stored.name)?
            .map(|prior| CatalogEntry::PutRlsPolicy(Box::new(prior))),
        CatalogEntry::DeleteRlsPolicy {
            tenant_id,
            collection,
            name,
        } => catalog
            .get_rls_policy(*tenant_id, collection, name)?
            .map(|prior| CatalogEntry::PutRlsPolicy(Box::new(prior))),
        CatalogEntry::PutRedactionPolicy(stored) => catalog
            .get_redaction_policy(stored.tenant_id, &stored.collection, &stored.for_role)?
            .map(|prior| CatalogEntry::PutRedactionPolicy(Box::new(prior))),
        CatalogEntry::DeleteRedactionPolicy {
            tenant_id,
            collection,
            for_role,
        } => catalog
            .get_redaction_policy(*tenant_id, collection, for_role)?
            .map(|prior| CatalogEntry::PutRedactionPolicy(Box::new(prior))),
        CatalogEntry::PutSchedule(def) => catalog
            .get_schedule_in_database(DatabaseId::new(def.database_id), def.tenant_id, &def.name)?
            .map(|prior| CatalogEntry::PutSchedule(Box::new(prior))),
        CatalogEntry::DeleteSchedule {
            database_id,
            tenant_id,
            name,
        } => catalog
            .get_schedule_in_database(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutSchedule(Box::new(prior))),
        CatalogEntry::PutAlertRule(def) => catalog
            .get_alert_rule(def.database_id, def.tenant_id, &def.name)?
            .map(|prior| CatalogEntry::PutAlertRule(Box::new(prior))),
        CatalogEntry::DeleteAlertRule {
            database_id,
            tenant_id,
            name,
        } => catalog
            .get_alert_rule(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutAlertRule(Box::new(prior))),
        // No image is captured for these. `reverse_create` refuses their puts,
        // and a lone delete of a keyed one is not restored.
        CatalogEntry::PurgeCollection { .. }
        | CatalogEntry::PutSequenceState(_)
        | CatalogEntry::ReserveSequenceRange { .. }
        | CatalogEntry::PutSynonymGroup(_)
        | CatalogEntry::DeleteSynonymGroup { .. }
        | CatalogEntry::PutCustomType(_)
        | CatalogEntry::DeleteCustomType { .. }
        | CatalogEntry::PutChangeStream(_)
        | CatalogEntry::DeleteChangeStream { .. }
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
        | CatalogEntry::MoveTenantCutover { .. }
        | CatalogEntry::PutOidcProvider(_)
        | CatalogEntry::DeleteOidcProvider { .. }
        | CatalogEntry::RecordWalTombstone { .. }
        | CatalogEntry::PruneCollectionPurgeLog { .. }
        | CatalogEntry::CloneDatabase { .. }
        | CatalogEntry::PutStreamingMaterializedView(_)
        | CatalogEntry::DeleteStreamingMaterializedView { .. }
        | CatalogEntry::PutScopeGrant(_)
        | CatalogEntry::DeleteScopeGrant { .. }
        | CatalogEntry::PutDatabaseQuota { .. }
        | CatalogEntry::DeleteDatabaseQuota { .. }
        | CatalogEntry::PutTenantQuota { .. }
        | CatalogEntry::DeleteTenantQuota { .. }
        | CatalogEntry::PutScopeQuota(_)
        | CatalogEntry::DeleteScopeQuota { .. }
        | CatalogEntry::CreateTopicIfAbsent(_)
        | CatalogEntry::DeleteTopicWithConsumerGroups { .. }
        | CatalogEntry::PutConsumerGroupIfAbsent(_)
        | CatalogEntry::DeleteConsumerGroup { .. }
        | CatalogEntry::PutCheckpoint(_)
        | CatalogEntry::DeleteCheckpoint { .. }
        | CatalogEntry::CompactHistory { .. }
        | CatalogEntry::PutColumnStats(_)
        | CatalogEntry::PutCloneCopyup { .. }
        | CatalogEntry::PutCloneTombstone { .. }
        | CatalogEntry::PutKvCloneTombstone { .. }
        | CatalogEntry::PutCloneSourceDrain(_)
        | CatalogEntry::DeleteCloneSourceDrain { .. }
        | CatalogEntry::PutArray(_)
        | CatalogEntry::DeleteArray { .. }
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
        | CatalogEntry::DeletePushProvider { .. } => None,
    };
    prior.as_ref().map(catalog_entry::encode).transpose()
}

/// The committed function with its module. The entry this image reverses can
/// remove the last reference to the module, and the catalog then drops it.
fn function_image(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> crate::Result<Option<CatalogEntry>> {
    let Some(mut prior) =
        catalog.get_committed_function_in_database(database_id, tenant_id, name)?
    else {
        return Ok(None);
    };
    attach_module(&mut prior, catalog)?;
    Ok(Some(CatalogEntry::PutFunction(Box::new(prior))))
}

/// Whether the catalog still holds exactly what `last` left behind: the row it
/// wrote, field for field, or no row when it is a delete.
///
/// This is the identity check of a row with no clock. Any later change to the
/// definition differs in at least one field and answers `false`. A later DDL
/// that writes the same definition again is not told apart, and a reversal
/// then removes or replaces a row equal to the one this transaction wrote.
pub(in crate::control::server::shared::session) fn holds_what_it_left(
    last: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<bool> {
    let left = match delete_key(last) {
        Some(_) => None,
        None => Some(catalog_entry::encode(last)?),
    };
    Ok(committed_before_image(last, catalog)? == left)
}
