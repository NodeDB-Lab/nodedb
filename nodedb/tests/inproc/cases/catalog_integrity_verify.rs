// SPDX-License-Identifier: BUSL-1.1

//! Verifier coverage: `verify_redb_integrity` reports `OrphanRow`
//! divergences symmetrically for every parent-replicated DDL type,
//! not just `Collection`. Plus a compile-time exhaustive classification
//! of every `CatalogEntry` variant so a new type cannot land without
//! declaring its integrity-check status here.

use super::catalog_integrity_helpers::*;
use nodedb::control::catalog_entry::CatalogEntry;
use nodedb::control::cluster::recovery_check::integrity::verify_redb_integrity;
use nodedb::control::security::catalog::auth_types::StoredOwner;

#[test]
fn verify_redb_integrity_flags_orphan_function() {
    let (_dir, catalog) = make_catalog();
    catalog.put_function(&make_function("f1")).unwrap();
    assert!(
        find_orphan(&catalog, "function").is_some(),
        "verify_redb_integrity must report OrphanRow(function) when a \
         StoredFunction exists without a matching StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_procedure() {
    let (_dir, catalog) = make_catalog();
    catalog.put_procedure(&make_procedure("p1")).unwrap();
    assert!(
        find_orphan(&catalog, "procedure").is_some(),
        "verify_redb_integrity must report OrphanRow(procedure) when a \
         StoredProcedure exists without a matching StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_trigger() {
    let (_dir, catalog) = make_catalog();
    catalog
        .put_collection(
            nodedb_types::DatabaseId::DEFAULT,
            &make_collection("orders"),
        )
        .unwrap();
    catalog
        .put_owner(&StoredOwner {
            database_id: 0,
            object_type: "collection".into(),
            object_name: "orders".into(),
            tenant_id: TENANT,
            owner_username: ADMIN.into(),
        })
        .unwrap();
    catalog.put_trigger(&make_trigger("t1", "orders")).unwrap();
    assert!(
        find_orphan(&catalog, "trigger").is_some(),
        "verify_redb_integrity must report OrphanRow(trigger) when a \
         StoredTrigger exists without a matching StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_materialized_view() {
    let (_dir, catalog) = make_catalog();
    catalog.put_materialized_view(&make_mv("mv1")).unwrap();
    assert!(
        find_orphan(&catalog, "materialized_view").is_some(),
        "verify_redb_integrity must report OrphanRow(materialized_view) \
         when a StoredMaterializedView exists without a matching \
         StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_sequence() {
    let (_dir, catalog) = make_catalog();
    catalog.put_sequence(&make_sequence("s1")).unwrap();
    assert!(
        find_orphan(&catalog, "sequence").is_some(),
        "verify_redb_integrity must report OrphanRow(sequence) when a \
         StoredSequence exists without a matching StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_schedule() {
    let (_dir, catalog) = make_catalog();
    catalog.put_schedule(&make_schedule("sch1")).unwrap();
    assert!(
        find_orphan(&catalog, "schedule").is_some(),
        "verify_redb_integrity must report OrphanRow(schedule) when a \
         ScheduleDef exists without a matching StoredOwner row"
    );
}

#[test]
fn verify_redb_integrity_flags_orphan_change_stream() {
    let (_dir, catalog) = make_catalog();
    catalog.put_change_stream(&make_stream("cs1")).unwrap();
    assert!(
        find_orphan(&catalog, "change_stream").is_some(),
        "verify_redb_integrity must report OrphanRow(change_stream) \
         when a ChangeStreamDef exists without a matching StoredOwner row"
    );
}

/// On a freshly-bootstrapped catalog (clean data dir, no DDL yet) the
/// startup integrity walk must complete with no divergences. The walk
/// opens every `_system.*` table it cross-checks; a table missing from
/// the bootstrap registry must surface as a `TableLoadError` divergence,
/// not a swallowed `tracing::error!`, so an empty divergence
/// list is positive proof that every walked table was bootstrapped —
/// and the list stays in lockstep with the walker automatically as new
/// tables are added to it.
///
/// Regression: `_system.continuous_aggregates` was omitted from the
/// bootstrap init list. Its loader returned `Err("table does not
/// exist")`, the walker logged an `ERROR` on every clean boot, and the
/// integrity check still reported "clean". "No CAs registered" is the
/// legitimate state for a fresh server — it must read back as an empty
/// set, not an error.
#[test]
fn fresh_catalog_loads_every_walked_table() {
    let (_dir, catalog) = make_catalog();

    let divergences = verify_redb_integrity(&catalog);
    assert!(
        divergences.is_empty(),
        "fresh catalog must pass the integrity walk with no divergences, got: {divergences:?}"
    );

    // Named guard for the exact table that was missing: it must load
    // and read back empty on a fresh server.
    let caggs = catalog
        .load_all_continuous_aggregates()
        .expect("continuous_aggregates must load on a fresh catalog");
    assert!(
        caggs.is_empty(),
        "a fresh catalog has no continuous aggregates registered"
    );
}

/// Exhaustive classification of every `CatalogEntry` variant for the
/// parent-owner invariant. Adding a new variant to `CatalogEntry` forces
/// this match to grow by one arm; reviewers decide `ParentReplicated`
/// (applier must call `owner::put_parent_owner`) or `Exempt`
/// (standalone objects, registry-only entries).
///
/// This function is never called at runtime — its value is purely the
/// compile-time exhaustiveness check.
#[allow(dead_code)]
enum VariantClass {
    ParentReplicated,
    Exempt,
}

#[allow(dead_code, clippy::match_same_arms)]
fn classify(entry: &CatalogEntry) -> VariantClass {
    match entry {
        CatalogEntry::PutCollection(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutCollectionIfAbsent(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutFunction(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutProcedure(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutTrigger(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutMaterializedView(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutStreamingMaterializedView(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutSequence(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutSchedule(_) => VariantClass::ParentReplicated,
        CatalogEntry::PutChangeStream(_) => VariantClass::ParentReplicated,

        CatalogEntry::DeactivateCollection { .. } => VariantClass::ParentReplicated,
        CatalogEntry::PurgeCollection { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteFunction { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteProcedure { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteTrigger { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteMaterializedView { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteStreamingMaterializedView { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteSequence { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteSchedule { .. } => VariantClass::ParentReplicated,
        CatalogEntry::DeleteChangeStream { .. } => VariantClass::ParentReplicated,

        // Continuous aggregates carry a parent-replicated definition row
        // plus an owner row (apply path calls `put_parent_owner` /
        // `delete_parent_owner`).
        CatalogEntry::PutContinuousAggregate(_) => VariantClass::ParentReplicated,
        CatalogEntry::DeleteContinuousAggregate { .. } => VariantClass::ParentReplicated,

        CatalogEntry::PutOwner(_) => VariantClass::Exempt,
        CatalogEntry::DeleteOwner { .. } => VariantClass::Exempt,

        // Index identity records are registry-only: each index's ownership row
        // is proposed separately by the CREATE / DROP handler as its own
        // `PutOwner` / `DeleteOwner`, so the applier writes no owner row here.
        CatalogEntry::PutIndexRecord(_) => VariantClass::Exempt,
        CatalogEntry::DeleteIndexRecord { .. } => VariantClass::Exempt,

        CatalogEntry::PutSequenceState(_) => VariantClass::Exempt,
        CatalogEntry::ReserveSequenceRange { .. } => VariantClass::Exempt,
        CatalogEntry::PutUser(_) => VariantClass::Exempt,
        CatalogEntry::DropUser { .. } => VariantClass::Exempt,
        CatalogEntry::PutRole(_) => VariantClass::Exempt,
        CatalogEntry::DeleteRole { .. } => VariantClass::Exempt,
        CatalogEntry::PutApiKey(_) => VariantClass::Exempt,
        CatalogEntry::RevokeApiKey { .. } => VariantClass::Exempt,
        CatalogEntry::PutAuthUser(_) => VariantClass::Exempt,
        CatalogEntry::DeleteAuthUser { .. } => VariantClass::Exempt,
        CatalogEntry::PutPermission(_) => VariantClass::Exempt,
        CatalogEntry::DeletePermission { .. } => VariantClass::Exempt,
        // Scope grants are their own row keyed by (scope, grantee); no
        // parent object and no owner row to verify.
        CatalogEntry::PutScopeGrant(_) => VariantClass::Exempt,
        CatalogEntry::DeleteScopeGrant { .. } => VariantClass::Exempt,
        CatalogEntry::PutTenant(_) => VariantClass::Exempt,
        CatalogEntry::PutTenantWithAdmin { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteTenant { .. } => VariantClass::Exempt,
        CatalogEntry::PutRlsPolicy(_) => VariantClass::Exempt,
        CatalogEntry::DeleteRlsPolicy { .. } => VariantClass::Exempt,
        CatalogEntry::PutRedactionPolicy(_) => VariantClass::Exempt,
        CatalogEntry::DeleteRedactionPolicy { .. } => VariantClass::Exempt,

        CatalogEntry::PutSynonymGroup(_) => VariantClass::Exempt,
        CatalogEntry::DeleteSynonymGroup { .. } => VariantClass::Exempt,
        CatalogEntry::PutSpatialRefSys(_) => VariantClass::Exempt,
        CatalogEntry::DropSpatialRefSys { .. } => VariantClass::Exempt,
        CatalogEntry::PutCredential(_) => VariantClass::Exempt,
        CatalogEntry::DropCredential { .. } => VariantClass::Exempt,

        // Custom types are registry-only objects (no owner row required).
        CatalogEntry::PutCustomType(_) => VariantClass::Exempt,
        CatalogEntry::DeleteCustomType { .. } => VariantClass::Exempt,

        // The purge-log prune trims log rows; it names no object and writes
        // no owner row.
        CatalogEntry::PruneCollectionPurgeLog { .. } => VariantClass::Exempt,

        // WAL replay barrier — replicated for replay correctness, but it is
        // not a parent object and carries no per-object owner row.
        CatalogEntry::RecordWalTombstone { .. } => VariantClass::Exempt,

        // Database descriptors and grants are catalog-level objects with
        // no per-object owner row — they are exempt from the parent-replicated
        // ownership invariant.
        CatalogEntry::PutDatabase(_) => VariantClass::Exempt,
        CatalogEntry::DeleteDatabase { .. } => VariantClass::Exempt,
        CatalogEntry::PutDatabaseGrant { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteDatabaseGrant { .. } => VariantClass::Exempt,
        CatalogEntry::PutDatabaseQuota { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteDatabaseQuota { .. } => VariantClass::Exempt,
        CatalogEntry::PutTenantQuota { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteTenantQuota { .. } => VariantClass::Exempt,
        // Scope token quotas are standalone config rows keyed by scope name.
        CatalogEntry::PutScopeQuota(_) => VariantClass::Exempt,
        CatalogEntry::DeleteScopeQuota { .. } => VariantClass::Exempt,
        // Retention policies are standalone rows keyed by
        // (database_id, tenant_id, name). The apply path writes no
        // StoredOwner row, so there is no orphan pair to verify.
        CatalogEntry::PutRetentionPolicy(_) => VariantClass::Exempt,
        CatalogEntry::DeleteRetentionPolicy { .. } => VariantClass::Exempt,
        // Alert rules are standalone rows keyed by
        // (database_id, tenant_id, name). The apply path writes no
        // StoredOwner row, so there is no orphan pair to verify.
        CatalogEntry::PutAlertRule(_) => VariantClass::Exempt,
        CatalogEntry::DeleteAlertRule { .. } => VariantClass::Exempt,
        // Topics and consumer groups are Event Plane delivery identities kept
        // in `_system.topics_ep`, `_system.topic_messages`, and
        // `_system.consumer_groups`. The apply path writes no StoredOwner row,
        // and the verifier walks none of those tables, so there is no orphan
        // pair to report.
        CatalogEntry::CreateTopicIfAbsent(_) => VariantClass::Exempt,
        CatalogEntry::DeleteTopicWithConsumerGroups { .. } => VariantClass::Exempt,
        CatalogEntry::PutConsumerGroupIfAbsent(_) => VariantClass::Exempt,
        CatalogEntry::DeleteConsumerGroup { .. } => VariantClass::Exempt,
        // Committed offsets are cursor state on an existing consumer group.
        // The apply path only raises them and writes no StoredOwner row.
        CatalogEntry::CommitConsumerOffsets { .. } => VariantClass::Exempt,
        // Version-history checkpoints are standalone rows in
        // `_system.checkpoints`, keyed by
        // (database_id, tenant_id, collection, doc_id, checkpoint_name). They name a
        // version vector on a document the collection already owns, so the
        // apply path writes no StoredOwner row and there is no orphan pair.
        CatalogEntry::PutCheckpoint(_) => VariantClass::Exempt,
        CatalogEntry::DeleteCheckpoint { .. } => VariantClass::Exempt,
        // COMPACT HISTORY deletes checkpoint rows and compacts the oplog. It
        // creates no object, so the apply path writes no StoredOwner row.
        CatalogEntry::CompactHistory { .. } => VariantClass::Exempt,
        // Vector model metadata and vector-index build parameters are
        // attribute rows on a collection column, keyed by
        // (database_id, tenant_id, collection, field). The index's own
        // ownership row is proposed separately by the CREATE / DROP handler
        // as `PutOwner` / `DeleteOwner`, so the apply path writes no
        // StoredOwner row and there is no orphan pair.
        CatalogEntry::PutVectorModel(_) => VariantClass::Exempt,
        CatalogEntry::DeleteVectorModel { .. } => VariantClass::Exempt,
        CatalogEntry::PutVectorIndexParams(_) => VariantClass::Exempt,
        CatalogEntry::DeleteVectorIndexParams { .. } => VariantClass::Exempt,
        // ANALYZE statistics are optimizer hints on a collection's columns,
        // keyed by (database_id, tenant_id, collection, column). The apply
        // path writes no StoredOwner row and there is no orphan pair.
        CatalogEntry::PutColumnStats(_) => VariantClass::Exempt,
        // Clone creates a new database descriptor; no per-object owner row needed.
        CatalogEntry::CloneDatabase { .. } => VariantClass::Exempt,
        // Move tenant cutover re-keys collections; no ownership object is created.
        CatalogEntry::MoveTenantCutover { .. } => VariantClass::Exempt,
        // Clone copy-on-write rows (copy-up mappings, source tombstones, and
        // source-drain claims) are bookkeeping on a clone collection the
        // catalog already owns. The apply path writes no StoredOwner row.
        CatalogEntry::PutCloneCopyup { .. } => VariantClass::Exempt,
        CatalogEntry::PutCloneTombstone { .. } => VariantClass::Exempt,
        CatalogEntry::PutKvCloneTombstone { .. } => VariantClass::Exempt,
        CatalogEntry::PutCloneSourceDrain { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteCloneSourceDrain { .. } => VariantClass::Exempt,
        // Array definitions are registry rows keyed by array id. The apply
        // path writes no StoredOwner row, so there is no orphan pair.
        CatalogEntry::PutArray { .. } => VariantClass::Exempt,
        CatalogEntry::DeleteArray { .. } => VariantClass::Exempt,
        // A scheduled backup's mark is scheduler state keyed by the schedule's
        // config incarnation. It names no catalog object.
        CatalogEntry::PutBackupScheduleMark { .. } => VariantClass::Exempt,
        // A mirror's cut state is progress of one database's link. It names
        // no owned catalog object.
        CatalogEntry::PutMirrorCutState { .. } => VariantClass::Exempt,
        // A status step moves one database's status. It names no owned catalog
        // object.
        CatalogEntry::StepMirrorStatus { .. } => VariantClass::Exempt,
        // A database descriptor carries no ownership invariant.
        CatalogEntry::ClaimMirrorDatabase(_) => VariantClass::Exempt,
        // A retention pin is a link's hold on the Raft logs. It names no owned
        // catalog object.
        CatalogEntry::PutMirrorPin(_) | CatalogEntry::DeleteMirrorPin { .. } => {
            VariantClass::Exempt
        }

        // OIDC providers are cluster-level identity-provider config; no
        // per-object owner row required.
        CatalogEntry::PutOidcProvider(_) => VariantClass::Exempt,
        CatalogEntry::DeleteOidcProvider { .. } => VariantClass::Exempt,
        CatalogEntry::RebootstrapMirror { .. } => VariantClass::Exempt,
        CatalogEntry::AdoptDeactivationTime { .. } => VariantClass::Exempt,
        // The lockdown flag is cluster-wide state. It names no owned catalog
        // object.
        CatalogEntry::PutEmergencyLockdown { .. }
        | CatalogEntry::ClearEmergencyLockdown
        | CatalogEntry::PutRecoveryKey { .. }
        | CatalogEntry::ClearRecoveryKey
        | CatalogEntry::PutBlacklistEntry { .. }
        | CatalogEntry::DeleteBlacklistEntry { .. }
        | CatalogEntry::PutPushProvider(_)
        | CatalogEntry::DeletePushProvider { .. } => VariantClass::Exempt,
    }
}
