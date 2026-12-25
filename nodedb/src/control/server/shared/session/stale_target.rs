// SPDX-License-Identifier: BUSL-1.1

//! The committed record behind each buffered entry.
//!
//! A buffered entry replaces or removes a whole record that its statement
//! read. COMMIT refuses the block when another commit changed or removed that
//! record since, so it never writes an old copy back.

use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::security::catalog::SystemCatalog;
use crate::control::server::shared::ddl::DdlError;
use crate::types::{DatabaseId, TenantId};

use super::ddl_buffer::{self, BufferedDdl};
use super::ddl_reversal::committed_before_image;

/// The committed record `entry` targets, encoded. `None` when there is none,
/// and for a kind that COMMIT does not compare. The match lists every entry,
/// so a new kind is placed here before it compiles.
pub fn committed_target(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> crate::Result<Option<Vec<u8>>> {
    let prior = match entry {
        // It writes only when the name is still free, so a collection another
        // commit created since is kept, not replaced.
        CatalogEntry::PutCollectionIfAbsent(_) => return Ok(None),
        CatalogEntry::PutUser(stored) => user(catalog, &stored.username)?,
        CatalogEntry::DropUser { username } => user(catalog, username)?,
        CatalogEntry::PutRole(stored) => role(catalog, &stored.name)?,
        CatalogEntry::DeleteRole { name } => role(catalog, name)?,
        CatalogEntry::PutCustomType(stored) => catalog
            .get_custom_type(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutCustomType(Box::new(prior))),
        CatalogEntry::DeleteCustomType {
            database_id,
            tenant_id,
            name,
        } => catalog
            .get_custom_type(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutCustomType(Box::new(prior))),
        CatalogEntry::PutSynonymGroup(stored) => catalog
            .get_synonym_group(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutSynonymGroup(Box::new(prior))),
        CatalogEntry::DeleteSynonymGroup {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_synonym_group(*database_id, *tenant_id, name)?
            .map(|prior| CatalogEntry::PutSynonymGroup(Box::new(prior))),
        CatalogEntry::PutChangeStream(stored) => catalog
            .get_change_stream(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutChangeStream(Box::new(prior))),
        CatalogEntry::DeleteChangeStream {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_change_stream(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutChangeStream(Box::new(prior))),
        CatalogEntry::PutStreamingMaterializedView(stored) => catalog
            .get_streaming_mv(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutStreamingMaterializedView(Box::new(prior))),
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_streaming_mv(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutStreamingMaterializedView(Box::new(prior))),
        CatalogEntry::PutTenant(stored) => tenant(catalog, stored.tenant_id)?,
        CatalogEntry::DeleteTenant { tenant_id } => tenant(catalog, *tenant_id)?,
        CatalogEntry::PutDatabase(stored) => catalog
            .get_database(stored.id)?
            .map(|prior| CatalogEntry::PutDatabase(Box::new(prior))),
        CatalogEntry::DeleteDatabase { db_id, .. } => catalog
            .get_database(DatabaseId::new(*db_id))?
            .map(|prior| CatalogEntry::PutDatabase(Box::new(prior))),
        CatalogEntry::PutDatabaseQuota { db_id, .. }
        | CatalogEntry::DeleteDatabaseQuota { db_id } => catalog
            .get_database_quota(DatabaseId::new(*db_id))?
            .map(|record| CatalogEntry::PutDatabaseQuota {
                db_id: *db_id,
                record: Box::new(record),
            }),
        CatalogEntry::PutTenantQuota {
            db_id, tenant_id, ..
        }
        | CatalogEntry::DeleteTenantQuota { db_id, tenant_id } => catalog
            .get_tenant_quota(DatabaseId::new(*db_id), TenantId::new(*tenant_id))?
            .map(|record| CatalogEntry::PutTenantQuota {
                db_id: *db_id,
                tenant_id: *tenant_id,
                record: Box::new(record),
            }),
        CatalogEntry::PutTrigger(stored) => {
            // The trigger's collection is part of what the statement read: a
            // collection another commit dropped or recreated refuses it too.
            let mut image = committed_before_image(entry, catalog)?.unwrap_or_default();
            let parent = catalog.get_committed_collection(
                stored.database_id,
                stored.tenant_id,
                &stored.collection,
            )?;
            if let Some(parent) = parent.filter(|parent| parent.is_active) {
                image.extend(format!("{:?}", parent.incarnation).into_bytes());
            }
            return Ok(Some(image));
        }
        CatalogEntry::PutScopeGrant(stored) => scope_grant(
            catalog,
            &stored.scope_name,
            &stored.grantee_type,
            &stored.grantee_id,
        )?,
        CatalogEntry::DeleteScopeGrant {
            scope_name,
            grantee_type,
            grantee_id,
        } => scope_grant(catalog, scope_name, grantee_type, grantee_id)?,
        CatalogEntry::PutOidcProvider(stored) => oidc_provider(catalog, &stored.provider_name)?,
        CatalogEntry::DeleteOidcProvider { name } => oidc_provider(catalog, name)?,
        CatalogEntry::PutAuthUser(stored) => return auth_user(catalog, &stored.id),
        CatalogEntry::DeleteAuthUser { id } => return auth_user(catalog, id),
        // RESTART sets the counter from the definition and replaces whatever
        // the counter holds, so it depends on the definition alone. A
        // concurrent `nextval` does not refuse it.
        CatalogEntry::PutSequenceState(stored) => catalog
            .get_sequence(stored.database_id, stored.tenant_id, &stored.name)?
            .map(|prior| CatalogEntry::PutSequence(Box::new(prior))),
        CatalogEntry::PurgeCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_collection(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|prior| CatalogEntry::PutCollection(Box::new(prior))),
        CatalogEntry::DeleteTopicWithConsumerGroups {
            database_id,
            tenant_id,
            name,
            ..
        } => catalog
            .get_committed_ep_topic(DatabaseId::new(*database_id), *tenant_id, name)?
            .map(|mut prior| {
                // A publish moves these. It does not change the topic.
                (prior.last_sequence, prior.last_lsn, prior.last_epoch) = (0, 0, 0);
                CatalogEntry::CreateTopicIfAbsent(Box::new(prior))
            }),
        CatalogEntry::DeleteConsumerGroup {
            database_id,
            tenant_id,
            stream_name,
            name,
            ..
        } => catalog
            .get_consumer_group(DatabaseId::new(*database_id), *tenant_id, stream_name, name)?
            .map(|prior| CatalogEntry::PutConsumerGroupIfAbsent(Box::new(prior))),
        CatalogEntry::PutCollection(_)
        | CatalogEntry::DeactivateCollection { .. }
        | CatalogEntry::PutMaterializedView(_)
        | CatalogEntry::DeleteMaterializedView { .. }
        | CatalogEntry::PutFunction(_)
        | CatalogEntry::DeleteFunction { .. }
        | CatalogEntry::PutProcedure(_)
        | CatalogEntry::DeleteProcedure { .. }
        | CatalogEntry::DeleteTrigger { .. }
        | CatalogEntry::PutSequence(_)
        | CatalogEntry::DeleteSequence { .. }
        | CatalogEntry::PutContinuousAggregate(_)
        | CatalogEntry::DeleteContinuousAggregate { .. }
        | CatalogEntry::PutIndexRecord(_)
        | CatalogEntry::DeleteIndexRecord { .. }
        | CatalogEntry::PutOwner(_)
        | CatalogEntry::DeleteOwner { .. }
        | CatalogEntry::PutRetentionPolicy(_)
        | CatalogEntry::DeleteRetentionPolicy { .. }
        | CatalogEntry::PutVectorIndexParams(_)
        | CatalogEntry::DeleteVectorIndexParams { .. }
        | CatalogEntry::PutVectorModel(_)
        | CatalogEntry::DeleteVectorModel { .. }
        | CatalogEntry::PutRlsPolicy(_)
        | CatalogEntry::DeleteRlsPolicy { .. }
        | CatalogEntry::PutRedactionPolicy(_)
        | CatalogEntry::DeleteRedactionPolicy { .. }
        | CatalogEntry::PutSchedule(_)
        | CatalogEntry::DeleteSchedule { .. }
        | CatalogEntry::PutAlertRule(_)
        | CatalogEntry::DeleteAlertRule { .. } => return committed_before_image(entry, catalog),
        // Not compared, for one of these reasons:
        // - It writes only while the name is free, or it fences itself on the
        //   row it expects.
        // - Its row is the whole statement: a grant, a revocation, a blacklist
        //   entry, a quota, or a record the statement replaces by intent.
        // - No transaction block buffers it.
        CatalogEntry::ReserveSequenceRange { .. }
        | CatalogEntry::PutApiKey(_)
        | CatalogEntry::RevokeApiKey { .. }
        | CatalogEntry::PutTenantWithAdmin { .. }
        | CatalogEntry::PutPermission(_)
        | CatalogEntry::DeletePermission { .. }
        | CatalogEntry::PutDatabaseGrant { .. }
        | CatalogEntry::DeleteDatabaseGrant { .. }
        | CatalogEntry::MoveTenantCutover { .. }
        | CatalogEntry::RecordWalTombstone { .. }
        | CatalogEntry::PruneCollectionPurgeLog { .. }
        | CatalogEntry::CloneDatabase { .. }
        | CatalogEntry::PutScopeQuota(_)
        | CatalogEntry::DeleteScopeQuota { .. }
        | CatalogEntry::CreateTopicIfAbsent(_)
        | CatalogEntry::PutConsumerGroupIfAbsent(_)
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
        | CatalogEntry::ClearRecoveryKey
        | CatalogEntry::PutBlacklistEntry { .. }
        | CatalogEntry::DeleteBlacklistEntry { .. }
        | CatalogEntry::PutPushProvider(_)
        | CatalogEntry::DeletePushProvider { .. } => return Ok(None),
    };
    prior.map(|prior| catalog_entry::encode(&prior)).transpose()
}

fn scope_grant(
    catalog: &SystemCatalog,
    scope_name: &str,
    grantee_type: &str,
    grantee_id: &str,
) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .load_scope_grants_for(grantee_type, grantee_id)?
        .into_iter()
        .find(|grant| grant.scope_name == scope_name)
        .map(|prior| CatalogEntry::PutScopeGrant(Box::new(prior))))
}

fn oidc_provider(catalog: &SystemCatalog, name: &str) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .get_oidc_provider(name)?
        .map(|prior| CatalogEntry::PutOidcProvider(Box::new(prior))))
}

/// The auth user `id`, encoded without its last login, which every request
/// of that user moves. The claims are a hash map with no fixed order, so they
/// are encoded sorted.
fn auth_user(catalog: &SystemCatalog, id: &str) -> crate::Result<Option<Vec<u8>>> {
    let Some(mut prior) = catalog.get_auth_user(id)? else {
        return Ok(None);
    };
    prior.last_seen = 0;
    let claims: std::collections::BTreeMap<_, _> = std::mem::take(&mut prior.synced_claims)
        .into_iter()
        .collect();
    let mut image = catalog_entry::encode(&CatalogEntry::PutAuthUser(Box::new(prior)))?;
    image.extend(format!("{claims:?}").into_bytes());
    Ok(Some(image))
}

fn user(catalog: &SystemCatalog, username: &str) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .get_user(username)?
        .map(|prior| CatalogEntry::PutUser(Box::new(prior))))
}

fn role(catalog: &SystemCatalog, name: &str) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .load_all_roles()?
        .into_iter()
        .find(|role| role.name == name)
        .map(|prior| CatalogEntry::PutRole(Box::new(prior))))
}

fn tenant(catalog: &SystemCatalog, tenant_id: u64) -> crate::Result<Option<CatalogEntry>> {
    Ok(catalog
        .load_all_tenants()?
        .into_iter()
        .find(|tenant| tenant.tenant_id == tenant_id)
        .map(|prior| CatalogEntry::PutTenant(Box::new(prior))))
}

/// The refusal of a COMMIT whose statement read a record that changed since.
pub(super) fn changed_since() -> DdlError {
    DdlError::new(
        "40001",
        "another transaction changed an object this transaction writes; \
         retry the transaction",
    )
}

/// Refuse the batch when a target changed after its statement.
pub fn check_unchanged(buffered: &[BufferedDdl], catalog: &SystemCatalog) -> crate::Result<()> {
    for item in buffered {
        let Some(seen) = &item.seen else { continue };
        let now = ddl_buffer::without_overlay(|| committed_target(&item.entry, catalog))?;
        if now != *seen {
            return Err(changed_since().into());
        }
    }
    Ok(())
}
