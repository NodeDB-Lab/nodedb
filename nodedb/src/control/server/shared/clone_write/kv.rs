// SPDX-License-Identifier: BUSL-1.1

//! KV engine CoW write interception (FieldSet / Delete).

use std::collections::HashSet;

use nodedb_types::TenantId;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::control::clone::copyup::{KvCopyUpParams, perform_kv_clone_copyup};
use crate::control::clone::tombstone::{KvTombstoneParams, perform_kv_clone_tombstone};
use crate::control::crs_context::crs_context_for;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::response_payload::payload_or_typed_error;
use crate::control::server::shared::session::ddl_buffer::buffered_clone_suppressions;
use crate::control::server::shared::sql::staging_predicates::require_affected_count;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TxnId};
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_physical::physical_task::PhysicalTask;

use super::copy_source::{clone_source_view, copy_source_key};
use super::policy::{admit_kv_stored_body, target_write_predicate};
use super::probes::{
    ProbeTarget, RawTarget, dispatch_data_plane_raw, fetch_kv_source_value, fetch_kv_target_value,
};
use super::util::{
    authorize_source_read, clone_engine_name, clone_write_requires_materialize,
    load_shadowed_clone, synthetic_affected_response, write_err,
};

/// What the copy-on-write decided for a KV delete on a shadowed clone.
/// Tombstones are deferred until authorization, write policy checks, and
/// any target delete succeed.
pub(super) struct KvCloneDelete {
    /// The delete narrowed to the keys the clone's target holds, which it
    /// still removes. `None` when the target holds none of them. Boxed: a
    /// plan dwarfs every other step the enums carrying this hold.
    pub narrowed: Option<Box<PhysicalPlan>>,
    /// Source-only keys the tombstones hid. The delete removed these rows
    /// from the clone's view, and the tombstones report no count of their own.
    pub source_only_hidden: u64,
    /// Bare collection name for recording tombstones after checks pass.
    pub target_collection: String,
    /// Keys to tombstone once all delete preconditions succeed.
    pub tombstones: Vec<String>,
}

/// One KV copy-on-write step.
pub(super) enum KvCloneStep {
    /// Dispatch the write as planned.
    Passthrough,
    /// A delete on a shadowed clone. The caller's mode removes the target's
    /// rows and records `tombstones`.
    Delete(KvCloneDelete),
}

/// Record KV clone tombstones after authorization, policy, and target checks
/// have succeeded.
pub(super) async fn record_kv_tombstones(
    state: &SharedState,
    tenant_id: TenantId,
    target_db_id: DatabaseId,
    target_collection: &str,
    tombstones: Vec<String>,
) -> crate::Result<()> {
    for kv_key in tombstones {
        perform_kv_clone_tombstone(KvTombstoneParams {
            tenant_id,
            state,
            target_db_id,
            target_collection,
            kv_key,
        })
        .await
        .map_err(|e| write_err(format!("clone kv tombstone: {e}")))?;
    }
    Ok(())
}

/// Handle KV CoW write interception (FieldSet / Delete). Inside transaction
/// `txn_id` the presence probes read its overlay, and a key the transaction
/// already tombstoned counts as absent from the source.
pub(super) async fn intercept_kv_clone_write(
    state: &SharedState,
    task: &PhysicalTask,
    identity: &AuthenticatedIdentity,
    tenant_id: TenantId,
    txn_id: Option<TxnId>,
) -> crate::Result<KvCloneStep> {
    let (collection_qualified, kv_key) = match &task.plan {
        PhysicalPlan::Kv(KvOp::FieldSet {
            collection, key, ..
        }) => (collection.as_str(), key.clone()),
        PhysicalPlan::Kv(KvOp::Delete {
            collection,
            keys,
            returning,
            rls_write_check,
            rls_filters,
            ..
        }) => {
            return intercept_kv_clone_delete(
                state,
                task,
                identity,
                KvDeleteTarget {
                    tenant_id,
                    collection,
                    keys,
                    has_returning: returning.is_some(),
                    rls_write_check,
                    rls_filters,
                    txn_id,
                },
            )
            .await;
        }
        _ => return Ok(KvCloneStep::Passthrough),
    };

    let db_id = task.database_id;
    let Some(clone) = load_shadowed_clone(
        state,
        tenant_id,
        db_id,
        collection_qualified,
        "clone kv write",
    )?
    else {
        return Ok(KvCloneStep::Passthrough);
    };

    authorize_source_read(state, identity, &clone.origin)?;

    let write_predicate = target_write_predicate(
        state,
        identity,
        tenant_id,
        db_id,
        &clone.qualified,
        &task.plan,
    )?;
    let crs = crs_context_for(state);

    if let Some(target_val) = fetch_kv_target_value(
        state,
        identity,
        ProbeTarget {
            tenant_id,
            db_id,
            collection_qualified,
            txn_id,
        },
        &kv_key,
    )
    .await
    .map_err(|e| write_err(format!("clone kv write probe: {e}")))?
    {
        if let Some(pred) = write_predicate.as_deref() {
            admit_kv_stored_body(
                pred,
                &target_val,
                &kv_key,
                tenant_id,
                &clone.qualified,
                &crs,
            )?;
        }
        return Ok(KvCloneStep::Passthrough);
    }

    let kv_key_str = String::from_utf8_lossy(&kv_key).into_owned();
    let catalog = state.credentials.catalog();
    let hidden = buffered_clone_suppressions(&clone.qualified)
        .kv_keys
        .contains(&kv_key_str)
        || catalog
            .is_kv_clone_tombstoned(&clone.qualified, &kv_key_str)
            .map_err(|e| write_err(format!("clone kv write: tombstone lookup: {e}")))?;

    let source = if hidden {
        None
    } else {
        let view = clone_source_view(
            state,
            tenant_id,
            &clone.origin,
            clone.desc.bitemporal,
            &clone.source_coll_qualified,
        );
        copy_source_key(state, identity, view, &kv_key)
            .await
            .map_err(|e| write_err(format!("clone kv copyup fetch: {e}")))?
    };

    let Some(source) = source else {
        if write_predicate.is_some() {
            return Err(clone_write_requires_materialize(
                state,
                db_id,
                &clone.coll_name,
                clone_engine_name(&clone.desc),
                "cannot update an unseen or absent key under a write policy on a shadowed clone",
            )?);
        }
        return Ok(KvCloneStep::Passthrough);
    };

    if let Some(pred) = write_predicate.as_deref()
        && admit_kv_stored_body(
            pred,
            &source.value,
            &kv_key,
            tenant_id,
            &clone.qualified,
            &crs,
        )
        .is_err()
    {
        return Err(clone_write_requires_materialize(
            state,
            db_id,
            &clone.coll_name,
            clone_engine_name(&clone.desc),
            "cannot update an unseen or absent key under a write policy on a shadowed clone",
        )?);
    }

    perform_kv_clone_copyup(KvCopyUpParams {
        state,
        tenant_id,
        target_db_id: db_id,
        target_collection: &clone.coll_name,
        source,
    })
    .await
    .map_err(|e| write_err(format!("clone kv copyup: {e}")))?;

    perform_kv_clone_tombstone(KvTombstoneParams {
        tenant_id,
        state,
        target_db_id: db_id,
        target_collection: &clone.coll_name,
        kv_key: kv_key_str,
    })
    .await
    .map_err(|e| write_err(format!("clone kv tombstone after copyup: {e}")))?;

    Ok(KvCloneStep::Passthrough)
}

/// The clone collection, keys and write gate a KV delete names.
struct KvDeleteTarget<'a> {
    tenant_id: TenantId,
    collection: &'a nodedb_types::QualifiedCollection,
    keys: &'a [Vec<u8>],
    has_returning: bool,
    rls_write_check: &'a nodedb_types::RlsWriteCheck,
    rls_filters: &'a [u8],
    txn_id: Option<TxnId>,
}

/// Validate preconditions for a KV delete on a shadowed clone, classify keys
/// into target-resident vs source-only, and queue tombstones without mutating
/// catalog state before every check passes.
async fn intercept_kv_clone_delete(
    state: &SharedState,
    task: &PhysicalTask,
    identity: &AuthenticatedIdentity,
    target: KvDeleteTarget<'_>,
) -> crate::Result<KvCloneStep> {
    let KvDeleteTarget {
        tenant_id,
        collection,
        keys,
        has_returning,
        rls_write_check,
        rls_filters,
        txn_id,
    } = target;
    let collection_qualified = collection.as_str();
    let db_id = task.database_id;
    let Some(clone) = load_shadowed_clone(
        state,
        tenant_id,
        db_id,
        collection_qualified,
        "clone kv delete",
    )?
    else {
        return Ok(KvCloneStep::Passthrough);
    };

    // Require source authorization before shape checks or source probes.
    authorize_source_read(state, identity, &clone.origin)?;

    // A row this delete hides only by tombstone lives in the source, so the
    // clone has no stored pre-image to project for it.
    if has_returning {
        return Err(crate::Error::BadRequest {
            detail: "RETURNING is not supported on a DELETE against a shadowed clone: \
                     rows hidden by tombstone have no stored pre-image to project. \
                     Materialize the clone first, or SELECT the rows before deleting."
                .to_string(),
        });
    }

    let write_predicate = target_write_predicate(
        state,
        identity,
        tenant_id,
        db_id,
        &clone.qualified,
        &task.plan,
    )?;
    let crs = crs_context_for(state);

    let mut keys_in_target: Vec<Vec<u8>> = Vec::new();
    let mut tombstones: Vec<String> = Vec::new();
    let mut source_only_hidden = 0u64;
    let mut seen_keys: HashSet<&[u8]> = HashSet::with_capacity(keys.len());

    let view = clone_source_view(
        state,
        tenant_id,
        &clone.origin,
        clone.desc.bitemporal,
        &clone.source_coll_qualified,
    );
    let catalog = state.credentials.catalog();
    let mut already_hidden = buffered_clone_suppressions(&clone.qualified).kv_keys;
    already_hidden.extend(
        catalog
            .list_kv_clone_tombstones(&clone.qualified)
            .map_err(|e| write_err(format!("clone kv delete: tombstone list: {e}")))?,
    );

    for key in keys {
        if !seen_keys.insert(key.as_slice()) {
            continue;
        }
        let key_str = String::from_utf8_lossy(key).into_owned();
        if let Some(target_val) = fetch_kv_target_value(
            state,
            identity,
            ProbeTarget {
                tenant_id,
                db_id,
                collection_qualified,
                txn_id,
            },
            key,
        )
        .await
        .map_err(|e| write_err(format!("clone kv delete probe: {e}")))?
        {
            if let Some(pred) = write_predicate.as_deref() {
                admit_kv_stored_body(pred, &target_val, key, tenant_id, &clone.qualified, &crs)?;
            }
            keys_in_target.push(key.clone());
            tombstones.push(key_str);
            continue;
        }

        let source_value = if already_hidden.contains(&key_str) {
            None
        } else {
            fetch_kv_source_value(state, identity, view, key)
                .await
                .map_err(|e| write_err(format!("clone kv delete source probe: {e}")))?
        };

        if let Some(pred) = write_predicate.as_deref() {
            let Some(src_val) = source_value else {
                return Err(clone_write_requires_materialize(
                    state,
                    db_id,
                    &clone.coll_name,
                    clone_engine_name(&clone.desc),
                    "cannot delete an unseen or absent key under a write policy on a shadowed clone",
                )?);
            };
            if admit_kv_stored_body(pred, &src_val, key, tenant_id, &clone.qualified, &crs).is_err()
            {
                return Err(clone_write_requires_materialize(
                    state,
                    db_id,
                    &clone.coll_name,
                    clone_engine_name(&clone.desc),
                    "cannot delete an unseen or absent key under a write policy on a shadowed clone",
                )?);
            }
            source_only_hidden += 1;
        } else if source_value.is_some() {
            source_only_hidden += 1;
        }
        tombstones.push(key_str);
    }

    let narrowed = (!keys_in_target.is_empty()).then(|| {
        Box::new(PhysicalPlan::Kv(KvOp::Delete {
            collection: collection.clone(),
            keys: keys_in_target,
            // Preserve the compiled write predicate so DP still checks every
            // target-resident key it removes.
            rls_write_check: rls_write_check.clone(),
            returning: None,
            rls_filters: rls_filters.to_vec(),
            provenance: None,
        }))
    });
    Ok(KvCloneStep::Delete(KvCloneDelete {
        narrowed,
        source_only_hidden,
        target_collection: clone.coll_name,
        tombstones,
    }))
}

fn surface_kv_delete_error(error: crate::Error, tenant_id: TenantId) -> crate::Error {
    match error {
        crate::Error::DataPlane(ErrorCode::RejectedAuthz { resource }) => {
            crate::Error::RejectedAuthz {
                tenant_id,
                resource,
            }
        }
        other => other,
    }
}

/// Outside a transaction: remove the target's rows of `delete`, then record
/// tombstones only once DP deletion succeeds, and return the combined count.
pub(super) async fn apply_kv_clone_delete(
    state: &SharedState,
    task: &PhysicalTask,
    delete: KvCloneDelete,
) -> crate::Result<Response> {
    let KvCloneDelete {
        narrowed,
        source_only_hidden,
        target_collection,
        tombstones,
    } = delete;
    let Some(narrowed) = narrowed else {
        record_kv_tombstones(
            state,
            task.tenant_id,
            task.database_id,
            &target_collection,
            tombstones,
        )
        .await?;
        return Ok(synthetic_affected_response(
            state.next_request_id(),
            crate::types::Lsn::new(0),
            source_only_hidden,
        ));
    };
    let resp = dispatch_data_plane_raw(
        state,
        RawTarget {
            tenant_id: task.tenant_id,
            vshard_id: task.vshard_id,
            database_id: task.database_id,
            txn_id: None,
        },
        *narrowed,
    )
    .await
    .map_err(|e| write_err(format!("clone kv delete dispatch: {e}")))?;

    let watermark_lsn = resp.watermark_lsn;
    let payload =
        payload_or_typed_error(resp).map_err(|e| surface_kv_delete_error(e, task.tenant_id))?;
    let dispatched = require_affected_count(&payload)
        .map_err(|e| write_err(format!("clone kv delete count: {e}")))?;
    record_kv_tombstones(
        state,
        task.tenant_id,
        task.database_id,
        &target_collection,
        tombstones,
    )
    .await?;
    Ok(synthetic_affected_response(
        state.next_request_id(),
        watermark_lsn,
        dispatched + source_only_hidden,
    ))
}
