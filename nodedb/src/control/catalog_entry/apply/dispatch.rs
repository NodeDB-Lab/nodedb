// SPDX-License-Identifier: BUSL-1.1

//! Exhaustive dispatch of a [`CatalogEntry`] to its per-family apply function.

use tracing::debug;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::types::CheckpointDoc;

use super::outcome::ApplyOutcome;

use super::{
    alert_rule, api_key, array, auth_user, backup_schedule, change_stream, checkpoint, clone_cow,
    collection, column_stats, consumer_group, continuous_aggregate, credential, custom_type,
    database, function, index_registry, materialized_view, mirror_cut, oidc_provider, owner,
    permission, procedure, quota, redaction, retention_policy, rls, role, schedule, scope_grant,
    scope_quota, sequence, spatial_ref_sys, streaming_materialized_view, synonym_group, tenant,
    topic, trigger, user, vector, wal_tombstone,
};

/// Apply `entry` to `catalog`.
///
/// A failed catalog write raises: skipping a committed metadata entry
/// diverges this node from the quorum. [`ApplyOutcome::Unchanged`] reports
/// that the entry wrote nothing, which still concludes its DDL.
/// [`ApplyOutcome::Refused`] reports an entry that breaks a role rule at its
/// log position; every node refuses it alike. Debug builds verify
/// referential integrity after every apply — release-gated because a full
/// rescan wedges `raft_tick_loop` on a node with a pre-existing orphan.
pub fn apply_to(
    entry: &CatalogEntry,
    catalog: &SystemCatalog,
) -> Result<ApplyOutcome, crate::Error> {
    let outcome = match entry {
        CatalogEntry::ClaimMirrorDatabase(descriptor) => {
            mirror_cut::claim_mirror(descriptor, catalog)?
        }
        CatalogEntry::RebootstrapMirror {
            database_id,
            entries,
        } => mirror_cut::rebootstrap(*database_id, entries, catalog)?,
        CatalogEntry::AdoptDeactivationTime {
            database_id,
            tenant_id,
            name,
            target_incarnation,
            target_descriptor_version,
            target_hlc,
            deactivated_at_ns,
        } => collection::adopt_deactivation_time(
            *database_id,
            *tenant_id,
            name,
            collection::AdoptDeactivationTarget {
                incarnation: *target_incarnation,
                descriptor_version: *target_descriptor_version,
                hlc: *target_hlc,
            },
            *deactivated_at_ns,
            catalog,
        )?,
        CatalogEntry::PutTenantWithAdmin { tenant, admin } => {
            tenant::put_with_admin(tenant, admin, catalog)?
        }
        CatalogEntry::PutUser(stored) => user::put(stored, catalog)?,
        CatalogEntry::PutRole(stored) => role::put(stored, catalog)?,
        CatalogEntry::DeleteRole { name } => role::delete(name, catalog)?,
        _ => {
            apply_to_inner(entry, catalog)?;
            ApplyOutcome::Applied
        }
    };
    if !outcome.wrote() {
        return Ok(outcome);
    }
    #[cfg(debug_assertions)]
    {
        // Narrow to OrphanRow (primary row without owner row, or vice versa).
        // DanglingReference is test-fixture hygiene / legitimate startup
        // state — leave those to the full startup-time verifier.
        use crate::control::cluster::recovery_check::divergence::DivergenceKind;
        let orphans: Vec<_> =
            crate::control::cluster::recovery_check::integrity::verify_redb_integrity(catalog)
                .into_iter()
                .filter(|d| matches!(d.kind, DivergenceKind::OrphanRow { .. }))
                .collect();
        if let Some(DivergenceKind::OrphanRow { kind, .. }) = orphans.first().map(|d| &d.kind) {
            crate::diag::catalog_apply_orphan_row(entry.kind(), kind, orphans.len());
            return Err(crate::Error::CatalogIntegrityViolation {
                entry_kind: entry.kind().to_string(),
                detail: format!(
                    "every parent-replicated Put* variant must write both the primary row \
                     and the StoredOwner row; orphan violations: {orphans:?}"
                ),
            });
        }
    }
    Ok(outcome)
}

fn apply_to_inner(entry: &CatalogEntry, catalog: &SystemCatalog) -> crate::Result<()> {
    match entry {
        CatalogEntry::PutCollection(stored) => collection::put(stored, catalog),
        CatalogEntry::PutCollectionIfAbsent(stored) => collection::put_if_absent(stored, catalog),
        CatalogEntry::DeactivateCollection {
            database_id,
            tenant_id,
            name,
            descriptor_version,
            modification_hlc,
        } => collection::deactivate(
            *database_id,
            *tenant_id,
            name,
            collection::DeactivateStamp {
                descriptor_version: *descriptor_version,
                modification_hlc: *modification_hlc,
            },
            catalog,
        ),
        CatalogEntry::PurgeCollection {
            database_id,
            tenant_id,
            name,
            ..
        } => {
            // Preserve an inactive row until post-apply storage reclaim
            // succeeds — the restart-durable same-name lifecycle barrier.
            // A node that never held the row has nothing to fence.
            let found = collection::prepare_purge(*database_id, *tenant_id, name, catalog)?;
            debug!(
                collection = %name,
                tenant = *tenant_id,
                found,
                "catalog_entry: purge preparation"
            );
            Ok(())
        }
        CatalogEntry::PutSequence(stored) => sequence::put(stored, catalog),
        CatalogEntry::DeleteSequence {
            database_id,
            tenant_id,
            name,
            ..
        } => sequence::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutSequenceState(state) => sequence::put_state(state, catalog),
        CatalogEntry::ReserveSequenceRange { expected, next } => {
            sequence::reserve_range(expected.as_deref(), next, catalog)
        }
        CatalogEntry::PutTrigger(stored) => trigger::put(stored, catalog),
        CatalogEntry::DeleteTrigger {
            database_id,
            tenant_id,
            name,
            ..
        } => trigger::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutFunction(stored) => function::put(stored, catalog),
        CatalogEntry::DeleteFunction {
            database_id,
            tenant_id,
            name,
            ..
        } => function::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutProcedure(stored) => procedure::put(stored, catalog),
        CatalogEntry::DeleteProcedure {
            database_id,
            tenant_id,
            name,
            ..
        } => procedure::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutSchedule(stored) => schedule::put(stored, catalog),
        CatalogEntry::DeleteSchedule {
            database_id,
            tenant_id,
            name,
        } => schedule::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutChangeStream(stored) => change_stream::put(stored, catalog),
        CatalogEntry::DeleteChangeStream {
            database_id,
            tenant_id,
            name,
            ..
        } => change_stream::delete(*database_id, *tenant_id, name, catalog),
        // Applied by `apply_to`, which reports a refused entry.
        CatalogEntry::PutUser(_) => Ok(()),
        CatalogEntry::DropUser { username } => user::delete(username, catalog),
        // Applied by `apply_to`, which reports a refused entry.
        CatalogEntry::PutRole(_) => Ok(()),
        // Applied by `apply_to`, which reports a refused entry.
        CatalogEntry::DeleteRole { .. } => Ok(()),
        CatalogEntry::PutApiKey(stored) => api_key::put(stored, catalog),
        CatalogEntry::RevokeApiKey { key_id } => api_key::revoke(key_id, catalog),
        CatalogEntry::PutAuthUser(stored) => auth_user::put(stored, catalog),
        CatalogEntry::DeleteAuthUser { id } => auth_user::delete(id, catalog),
        CatalogEntry::PutMaterializedView(stored) => materialized_view::put(stored, catalog),
        CatalogEntry::DeleteMaterializedView {
            database_id,
            tenant_id,
            name,
            ..
        } => materialized_view::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutStreamingMaterializedView(definition) => {
            streaming_materialized_view::put(definition, catalog)
        }
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id,
            tenant_id,
            name,
        } => streaming_materialized_view::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutContinuousAggregate(stored) => continuous_aggregate::put(stored, catalog),
        CatalogEntry::DeleteContinuousAggregate {
            database_id,
            tenant_id,
            name,
            ..
        } => continuous_aggregate::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutTenant(stored) => tenant::put(stored, catalog),
        // Applied by `apply_to` so its commit outcome can suppress post-apply.
        CatalogEntry::PutTenantWithAdmin { .. } | CatalogEntry::ClaimMirrorDatabase(_) => Ok(()),
        CatalogEntry::DeleteTenant { tenant_id } => tenant::delete(*tenant_id, catalog),
        CatalogEntry::PutRlsPolicy(stored) => rls::put(stored, catalog),
        CatalogEntry::DeleteRlsPolicy {
            tenant_id,
            collection,
            name,
        } => rls::delete(*tenant_id, collection, name, catalog),
        CatalogEntry::PutRedactionPolicy(stored) => redaction::put(stored, catalog),
        CatalogEntry::DeleteRedactionPolicy {
            tenant_id,
            collection,
            for_role,
        } => redaction::delete(*tenant_id, collection, for_role, catalog),
        CatalogEntry::PutPermission(stored) => permission::put(stored, catalog),
        CatalogEntry::DeletePermission {
            target,
            grantee,
            permission: perm,
        } => permission::delete(target, grantee, perm, catalog),
        CatalogEntry::PutScopeGrant(stored) => scope_grant::put(stored, catalog),
        CatalogEntry::DeleteScopeGrant {
            scope_name,
            grantee_type,
            grantee_id,
        } => scope_grant::delete(scope_name, grantee_type, grantee_id, catalog),
        CatalogEntry::PutIndexRecord(record) => index_registry::put(record, catalog),
        CatalogEntry::DeleteIndexRecord {
            database_id,
            tenant_id,
            name,
            ..
        } => index_registry::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutOwner(stored) => owner::put(stored, catalog),
        CatalogEntry::DeleteOwner {
            object_type,
            database_id,
            tenant_id,
            object_name,
        } => owner::delete(object_type, *database_id, *tenant_id, object_name, catalog),
        CatalogEntry::PutSynonymGroup(stored) => synonym_group::put(stored, catalog),
        CatalogEntry::DeleteSynonymGroup {
            database_id,
            tenant_id,
            name,
            ..
        } => synonym_group::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutCustomType(stored) => custom_type::put(stored, catalog),
        CatalogEntry::DeleteCustomType {
            database_id,
            tenant_id,
            name,
        } => custom_type::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutDatabase(descriptor) => database::put(descriptor, catalog),
        CatalogEntry::DeleteDatabase { db_id } => database::delete(*db_id, catalog),
        CatalogEntry::PutDatabaseGrant {
            db_id,
            user_id,
            privilege,
        } => database::put_grant(*db_id, *user_id, privilege, catalog),
        CatalogEntry::DeleteDatabaseGrant {
            db_id,
            user_id,
            privilege,
        } => database::delete_grant(*db_id, *user_id, privilege, catalog),
        CatalogEntry::CloneDatabase {
            target_descriptor,
            source_db_id,
            incarnation,
        } => database::clone_apply(target_descriptor, *source_db_id, *incarnation, catalog),
        CatalogEntry::PutOidcProvider(provider) => oidc_provider::put(provider, catalog),
        CatalogEntry::DeleteOidcProvider { name } => oidc_provider::delete(name, catalog),
        CatalogEntry::RecordWalTombstone {
            database_id,
            tenant_id,
            collection,
            purge_lsn,
        } => wal_tombstone::record(*database_id, *tenant_id, collection, *purge_lsn, catalog),
        CatalogEntry::PruneCollectionPurgeLog { cutoff_ms } => catalog
            .prune_collection_purge_log(*cutoff_ms)
            .map(|_pruned| ()),
        CatalogEntry::PutDatabaseQuota { db_id, record } => {
            quota::put_database(*db_id, record, catalog)
        }
        CatalogEntry::DeleteDatabaseQuota { db_id } => quota::delete_database(*db_id, catalog),
        CatalogEntry::PutEmergencyLockdown {
            reason,
            set_by,
            set_at_ms,
        } => super::emergency::put(reason, set_by, *set_at_ms, catalog),
        CatalogEntry::ClearEmergencyLockdown => super::emergency::clear(catalog),
        CatalogEntry::PutRecoveryKey {
            hash,
            set_by,
            set_at_ms,
        } => super::emergency::put_recovery_key(hash, set_by, *set_at_ms, catalog),
        CatalogEntry::ClearRecoveryKey => super::emergency::clear_recovery_key(catalog),
        CatalogEntry::PutBlacklistEntry {
            key,
            kind,
            reason,
            created_by,
            created_at,
            expires_at,
            ..
        } => {
            catalog.put_blacklist_entry(&crate::control::security::catalog::StoredBlacklistEntry {
                key: key.clone(),
                kind: kind.clone(),
                reason: reason.clone(),
                created_by: created_by.clone(),
                created_at: *created_at,
                expires_at: *expires_at,
            })
        }
        CatalogEntry::DeleteBlacklistEntry { key } => {
            catalog.delete_blacklist_entry(key).map(|_| ())
        }
        CatalogEntry::PutTenantQuota {
            db_id,
            tenant_id,
            record,
        } => quota::put_tenant(*db_id, *tenant_id, record, catalog),
        CatalogEntry::DeleteTenantQuota { db_id, tenant_id } => {
            quota::delete_tenant(*db_id, *tenant_id, catalog)
        }
        CatalogEntry::PutScopeQuota(stored) => scope_quota::put(stored, catalog),
        CatalogEntry::DeleteScopeQuota { scope_name } => scope_quota::delete(scope_name, catalog),
        CatalogEntry::PutRetentionPolicy(def) => retention_policy::put(def, catalog),
        CatalogEntry::DeleteRetentionPolicy {
            database_id,
            tenant_id,
            name,
            ..
        } => retention_policy::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutAlertRule(def) => alert_rule::put(def, catalog),
        CatalogEntry::DeleteAlertRule {
            database_id,
            tenant_id,
            name,
        } => alert_rule::delete(*database_id, *tenant_id, name, catalog),
        CatalogEntry::CreateTopicIfAbsent(def) => topic::create_if_absent(def, catalog),
        CatalogEntry::DeleteTopicWithConsumerGroups {
            database_id,
            tenant_id,
            name,
            ..
        } => topic::delete_with_consumer_groups(*database_id, *tenant_id, name, catalog),
        CatalogEntry::PutConsumerGroupIfAbsent(def) => consumer_group::put_if_absent(def, catalog),
        CatalogEntry::DeleteConsumerGroup {
            database_id,
            tenant_id,
            stream_name,
            name,
            ..
        } => consumer_group::delete(*database_id, *tenant_id, stream_name, name, catalog),
        CatalogEntry::PutCheckpoint(record) => checkpoint::put(record, catalog),
        CatalogEntry::DeleteCheckpoint {
            database_id,
            tenant_id,
            collection,
            doc_id,
            checkpoint_name,
        } => checkpoint::delete(
            CheckpointDoc::new(*database_id, *tenant_id, collection, doc_id),
            checkpoint_name,
            catalog,
        ),
        CatalogEntry::CompactHistory {
            tenant_id,
            database_id,
            collection,
            doc_id,
            before_timestamp,
            target_version_json,
        } => checkpoint::compact_history(
            CheckpointDoc::new(*database_id, *tenant_id, collection, doc_id),
            *before_timestamp,
            target_version_json,
            catalog,
        ),
        CatalogEntry::PutVectorModel(entry) => vector::put_model(entry, catalog),
        CatalogEntry::DeleteVectorModel {
            database_id,
            tenant_id,
            collection,
            column,
        } => vector::delete_model(*database_id, *tenant_id, collection, column, catalog),
        CatalogEntry::PutVectorIndexParams(entry) => vector::put_params(entry, catalog),
        CatalogEntry::DeleteVectorIndexParams {
            database_id,
            tenant_id,
            collection,
            field_name,
            ..
        } => vector::delete_params(*database_id, *tenant_id, collection, field_name, catalog),
        CatalogEntry::PutColumnStats(rows) => column_stats::put_rows(rows, catalog),
        CatalogEntry::PutCloneCopyup {
            database_id,
            tenant_id,
            collection,
            source_surrogate,
            target_surrogate,
        } => clone_cow::put_copyup(
            clone_target(*database_id, *tenant_id, collection),
            *source_surrogate,
            *target_surrogate,
            catalog,
        ),
        CatalogEntry::PutCloneTombstone {
            database_id,
            tenant_id,
            collection,
            source_surrogate,
        } => clone_cow::put_tombstone(
            clone_target(*database_id, *tenant_id, collection),
            *source_surrogate,
            catalog,
        ),
        CatalogEntry::PutKvCloneTombstone {
            database_id,
            tenant_id,
            collection,
            kv_key,
        } => clone_cow::put_kv_tombstone(
            clone_target(*database_id, *tenant_id, collection),
            kv_key,
            catalog,
        ),
        CatalogEntry::PutArray(stored) => array::put(stored, catalog),
        CatalogEntry::DeleteArray {
            database_id,
            tenant_id,
            name,
            moved_to,
            ..
        } => array::delete(
            *database_id,
            *tenant_id,
            name,
            moved_to.map(|m| m.target_db_id),
            catalog,
        ),
        CatalogEntry::PutCloneSourceDrain(row) => catalog.put_clone_source_drain(row),
        CatalogEntry::DeleteCloneSourceDrain {
            clone_database,
            tenant_id,
            clone_collection,
        } => catalog.delete_clone_source_drain(*clone_database, *tenant_id, clone_collection),
        CatalogEntry::MoveTenantCutover {
            tenant_id,
            source_db_id,
            target_db_id,
            collections,
        } => tenant::move_cutover(
            *tenant_id,
            *source_db_id,
            *target_db_id,
            collections,
            catalog,
        ),
        // Offsets live in the Event-Plane offset store, not the catalog.
        // The post-apply writes them.
        CatalogEntry::CommitConsumerOffsets(_) => Ok(()),
        CatalogEntry::PutBackupScheduleMark(mark) => backup_schedule::raise_mark(mark, catalog),
        CatalogEntry::PutMirrorCutState { database_id, state } => {
            mirror_cut::raise(*database_id, state, catalog)
        }
        CatalogEntry::StepMirrorStatus { database_id, step } => {
            mirror_cut::step_status(*database_id, step, catalog)
        }
        CatalogEntry::PutMirrorPin(pin) => catalog.raise_mirror_pin(pin),
        CatalogEntry::DeleteMirrorPin { link_id } => catalog.delete_mirror_pin(*link_id),
        CatalogEntry::PutSpatialRefSys(def) => spatial_ref_sys::define(def, catalog),
        CatalogEntry::DropSpatialRefSys { srid } => spatial_ref_sys::retire(*srid, catalog),
        CatalogEntry::PutCredential(row) => credential::put(row, catalog),
        CatalogEntry::DropCredential { tenant_id, name } => {
            credential::remove(*tenant_id, name, catalog)
        }
        // Applied by `apply_to`, which reports Unchanged or Refused outcomes.
        CatalogEntry::RebootstrapMirror { .. } | CatalogEntry::AdoptDeactivationTime { .. } => {
            Ok(())
        }
    }
}

/// The clone collection a copy-on-write entry names.
fn clone_target(database_id: u64, tenant_id: u64, collection: &str) -> clone_cow::CloneTarget<'_> {
    clone_cow::CloneTarget {
        database_id,
        tenant_id,
        collection,
    }
}
