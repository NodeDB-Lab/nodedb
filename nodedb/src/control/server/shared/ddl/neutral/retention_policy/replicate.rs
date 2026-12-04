// SPDX-License-Identifier: BUSL-1.1

//! Replicated writes for the retention policy DDL handlers.
//!
//! Every mutation of `_system.retention_policies` proposes a `CatalogEntry`,
//! so each node writes the row and installs the definition in its own
//! `RetentionPolicyRegistry`. A policy created on one node enforces on all.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::state::SharedState;
use crate::engine::timeseries::retention_policy::RetentionPolicyDef;

use super::super::super::result::DdlError;
use super::super::replicate::propose_and_apply_async;
use super::RETENTION_POLICIES_CRDT_COLLECTION;

/// Propose the full policy record. CREATE and ALTER both re-put the row.
///
/// The leader validates before proposing, so apply never rejects.
pub(super) async fn propose_put(
    state: &SharedState,
    def: &RetentionPolicyDef,
) -> Result<(), DdlError> {
    let entry = CatalogEntry::PutRetentionPolicy(Box::new(def.clone()));
    propose_and_apply_async(state, &entry).await
}

/// Propose removal of the policy row and the registry entry on every node.
pub(super) async fn propose_delete(
    state: &SharedState,
    def: &RetentionPolicyDef,
) -> Result<(), DdlError> {
    let entry = CatalogEntry::DeleteRetentionPolicy {
        database_id: def.database_id,
        tenant_id: def.tenant_id,
        name: def.name.clone(),
        collection: def.collection.clone(),
    };
    propose_and_apply_async(state, &entry).await
}

/// Publish the CRDT definition notice and register downsample continuous
/// aggregates for a newly committed retention policy.
pub(crate) async fn apply_created_effects(
    state: &SharedState,
    def: &RetentionPolicyDef,
) -> Result<(), DdlError> {
    super::super::system_notice::SystemNotice {
        state,
        database_id: DatabaseId::new(def.database_id),
        tenant_id: def.tenant_id,
        collection: RETENTION_POLICIES_CRDT_COLLECTION,
        document_id: def.name.clone(),
    }
    .upsert(def);

    if def.downsample_tiers().is_empty() {
        return Ok(());
    }
    crate::engine::timeseries::retention_policy::autowire::register_tiers(state, def)
        .await
        .map_err(|e| DdlError::from_error_in_context("failed to auto-wire aggregates", &e))
}

/// Publish the CRDT removal notice and unregister downsample continuous
/// aggregates for a committed policy drop.
pub(crate) async fn apply_dropped_effects(state: &SharedState, def: &RetentionPolicyDef) {
    super::super::system_notice::SystemNotice {
        state,
        database_id: DatabaseId::new(def.database_id),
        tenant_id: def.tenant_id,
        collection: RETENTION_POLICIES_CRDT_COLLECTION,
        document_id: def.name.clone(),
    }
    .delete();

    if !def.downsample_tiers().is_empty()
        && let Err(e) =
            crate::engine::timeseries::retention_policy::autowire::unregister_tiers(state, def)
                .await
    {
        crate::diag::retention_autowire_orphaned(
            &e,
            def.database_id,
            def.tenant_id,
            &def.name,
            &def.collection,
        );
        tracing::warn!(
            policy = def.name,
            error = %e,
            "failed to unregister some auto-wired aggregates (continuing drop)"
        );
    }
}
