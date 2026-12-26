// SPDX-License-Identifier: BUSL-1.1

//! Durable provisioning of push system collections, secondary indexes, and
//! default RLS policies via the metadata Raft proposer, cached per `SharedState`.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::{propose_catalog_batch_async, propose_catalog_entry_async};
use crate::control::planner::sql_plan_convert::convert::db_qualified;
use crate::control::security::catalog::{
    IndexBuildState, StoredCollection, StoredIndex, StoredRlsPolicy, SystemCatalog,
};
use crate::control::security::deny::DenyMode;
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::{
    PUSH_DELIVERIES_COLLECTION, PUSH_DEVICES_COLLECTION, PUSH_OUTBOX_COLLECTION,
    PUSH_OUTBOX_STREAM, now_unix_ms,
};

fn stored_index(name: &str, path: &str) -> StoredIndex {
    StoredIndex {
        name: name.to_string(),
        field: path.to_string(),
        unique: false,
        case_insensitive: false,
        predicate: None,
        state: IndexBuildState::Ready,
        owner: "system".to_string(),
    }
}

fn collection_indexes(name: &str) -> Vec<StoredIndex> {
    match name {
        PUSH_DEVICES_COLLECTION => vec![
            stored_index("idx_push_devices_user_id", "$.user_id"),
            stored_index("idx_push_devices_fcm_token", "$.fcm_token"),
        ],
        PUSH_DELIVERIES_COLLECTION => {
            vec![stored_index("idx_push_deliveries_status", "$.status")]
        }
        _ => Vec::new(),
    }
}

/// Propose `entry` unless `exists` finds its row under the DDL preparation
/// lock. Two nodes can provision one scope at once, and the entry replaces
/// the row it finds.
async fn put_if_missing(
    state: &SharedState,
    entry: CatalogEntry,
    exists: impl FnOnce(&SystemCatalog) -> crate::Result<bool>,
) -> crate::Result<()> {
    propose_catalog_batch_async(state, |catalog| {
        Ok(if exists(catalog)? {
            Vec::new()
        } else {
            vec![entry]
        })
    })
    .await?;
    Ok(())
}

async fn attach_default_rls_policies(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
) -> crate::Result<()> {
    let tid = tenant_id.as_u64();
    let created_at = now_unix_ms() / 1_000;
    let specs: [(&str, &str, PolicyMode, RlsPredicate, &str); 3] = [
        (
            PUSH_DEVICES_COLLECTION,
            "_push_devices_owner_only",
            PolicyMode::Permissive,
            RlsPredicate::Compare {
                field: "user_id".to_string(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("id".to_string()),
            },
            "user_id = $auth.id",
        ),
        (
            PUSH_OUTBOX_COLLECTION,
            "_push_outbox_system_only",
            PolicyMode::Restrictive,
            RlsPredicate::AlwaysFalse,
            "false",
        ),
        (
            PUSH_DELIVERIES_COLLECTION,
            "_push_deliveries_system_only",
            PolicyMode::Restrictive,
            RlsPredicate::AlwaysFalse,
            "false",
        ),
    ];
    for (col, policy_name, mode, pred, predicate_text) in specs {
        let qualified = db_qualified(database_id, col);
        if state.rls.policy_exists(tid, &qualified, policy_name) {
            continue;
        }
        let policy = RlsPolicy {
            name: policy_name.to_string(),
            collection: qualified,
            display_collection: col.to_string(),
            tenant_id: tid,
            policy_type: PolicyType::All,
            compiled_predicate: Some(pred),
            mode,
            on_deny: DenyMode::Silent,
            enabled: true,
            created_by: "system".to_string(),
            created_at,
        };
        let stored = StoredRlsPolicy::from_runtime(&policy, database_id, predicate_text)?;
        let entry = CatalogEntry::PutRlsPolicy(Box::new(stored));
        put_if_missing(state, entry, |_| {
            Ok(state
                .rls
                .policy_exists(tid, &policy.collection, policy_name))
        })
        .await?;
    }
    Ok(())
}

/// Ensure `_push_devices`, `_push_outbox`, and `_push_deliveries` exist durably
/// in the system catalog with secondary indexes and default RLS policies for
/// `(database_id, tenant_id)`. Cached on `state.push_providers`.
pub async fn ensure_push_collections(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
) -> crate::Result<()> {
    let tid = tenant_id.as_u64();
    if state.push_providers.is_scope_provisioned(database_id, tid) {
        return Ok(());
    }
    let catalog = state.credentials.catalog();
    for name in [
        PUSH_DEVICES_COLLECTION,
        PUSH_OUTBOX_COLLECTION,
        PUSH_DELIVERIES_COLLECTION,
    ] {
        if catalog.get_collection(database_id, tid, name)?.is_some() {
            continue;
        }
        let mut coll = StoredCollection::new(tid, name, "system");
        coll.database_id = database_id;
        coll.declared_primary_key = vec!["id".to_string()];
        coll.indexes = collection_indexes(name);
        let entry = CatalogEntry::PutCollectionIfAbsent(Box::new(coll));
        propose_catalog_entry_async(state, &entry).await?;
    }
    attach_default_rls_policies(state, database_id, tenant_id).await?;
    ensure_push_outbox_stream(state, database_id, tenant_id).await?;
    state
        .push_providers
        .mark_scope_provisioned(database_id, tid);
    Ok(())
}

/// Ensure the internal `_push_outbox_stream` change stream watching
/// `_push_outbox` (`INSERT` events) and its `_push:<tenant_id>` consumer group
/// exist in the catalog / stream registry.
pub async fn ensure_push_outbox_stream(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
) -> crate::Result<()> {
    let tid = tenant_id.as_u64();
    if state
        .stream_registry
        .get(database_id, tid, PUSH_OUTBOX_STREAM)
        .is_none()
    {
        let def = crate::event::cdc::stream_def::ChangeStreamDef {
            database_id,
            tenant_id: tid,
            name: PUSH_OUTBOX_STREAM.to_string(),
            collection: PUSH_OUTBOX_COLLECTION.to_string(),
            op_filter: crate::event::cdc::stream_def::OpFilter {
                insert: true,
                update: false,
                delete: false,
            },
            format: crate::event::cdc::stream_def::StreamFormat::Json,
            retention: crate::event::cdc::stream_def::RetentionConfig::default(),
            compaction: crate::event::cdc::stream_def::CompactionConfig::default(),
            webhook: Default::default(),
            late_data: crate::event::cdc::stream_def::LateDataPolicy::default(),
            kafka: Default::default(),
            owner: "system".to_string(),
            created_at: now_unix_ms() / 1_000,
            subscriber_roles: Vec::new(),
            modification_hlc: nodedb_types::Hlc::ZERO,
        };
        let entry = CatalogEntry::PutChangeStream(Box::new(def));
        put_if_missing(state, entry, |catalog| {
            Ok(catalog
                .get_change_stream(database_id, tid, PUSH_OUTBOX_STREAM)?
                .is_some())
        })
        .await?;
    }
    let group_name = format!("_push:{tid}");
    if state
        .group_registry
        .get(database_id, tid, PUSH_OUTBOX_STREAM, &group_name)
        .is_none()
    {
        let group = crate::event::cdc::consumer_group::ConsumerGroupDef {
            database_id,
            tenant_id: tid,
            name: group_name,
            stream_name: PUSH_OUTBOX_STREAM.to_string(),
            owner: "_system_push".to_string(),
            created_at: now_unix_ms() / 1_000,
            modification_hlc: nodedb_types::Hlc::ZERO,
        };
        let entry = CatalogEntry::PutConsumerGroupIfAbsent(Box::new(group));
        propose_catalog_entry_async(state, &entry).await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "store_ops_provision_tests.rs"]
mod tests;
