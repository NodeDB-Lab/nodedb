// SPDX-License-Identifier: BUSL-1.1

//! Event Plane integration: the permission step.
//!
//! The Event Plane passes every event it takes off a core's ring through
//! [`apply_ring_events`], in ring order. An event for a permission table or a
//! governed collection updates the cache. Every event advances the core's
//! apply progress, so lease coverage can tell how far the cache reflects the
//! core's writes (see [`super::sync_state`]).
//!
//! Events rebuilt from the WAL during catch-up never pass through here. Their
//! ring copies do, or, when the ring dropped them, a reload covers their
//! writes.

use std::sync::Arc;

use tracing::debug;

use crate::event::types::WriteEvent;

use super::cache::PermissionCache;
use super::invalidation;
use super::scope::TreeKey;
use super::types::PermissionGrant;

/// Apply the permission effect of `events`, taken off core `core_id`'s ring
/// in ring order, and advance that core's apply progress.
///
/// Holds the write lock for the whole batch and across no await. `notify`
/// wakes the coverage waits for this core.
pub async fn apply_ring_events(
    core_id: usize,
    events: &[WriteEvent],
    cache: &Arc<tokio::sync::RwLock<PermissionCache>>,
    notify: &tokio::sync::Notify,
) {
    if events.is_empty() {
        return;
    }
    // A test parks the permission step here to prove a permission-row write
    // is not acknowledged before the step applies it. The gate sits before
    // the lock, so a reload can still run.
    #[cfg(feature = "failpoints")]
    crate::control::fail_gate::wait(
        crate::fail_point::FailScope::Any,
        "permission_tree::before_apply",
    )
    .await;
    {
        let mut guard = cache.write().await;
        for event in events {
            if event.op.is_data_event()
                && !guard.progress().covered_by_reload(core_id, event.sequence)
            {
                apply_event(&mut guard, event);
            }
            guard.progress_mut().note_consumed(core_id, event.sequence);
        }
    }
    notify.notify_waiters();
}

/// Apply one data event to the cache when its collection is a permission
/// table or a governed collection of a registered tree.
fn apply_event(cache: &mut PermissionCache, event: &WriteEvent) {
    // An event carries the qualified name of its database's collection. A
    // name that is not qualified for that database names no tree source.
    let Ok(key) = TreeKey::from_qualified(
        event.database_id,
        event.tenant_id.as_u64(),
        event.collection.as_ref(),
    ) else {
        return;
    };
    let scope = key.scope;

    let is_permission_table = cache.tree_defs_using_permission_table(&key);
    let is_resource_graph = cache.tree_defs_using_graph(&key);

    if !is_permission_table && !is_resource_graph {
        return;
    }

    let new_val = event
        .new_value
        .as_ref()
        .and_then(|b| crate::data::executor::response_codec::decode_body_plain_json(b).ok());

    match event.op {
        crate::event::types::WriteOp::Insert | crate::event::types::WriteOp::Update => {
            if is_permission_table
                && let Some(ref val) = new_val
                && let Some(grant) = extract_grant(val)
            {
                invalidation::on_grant_upsert(cache, scope, &grant);
            }
            if is_resource_graph && let Some(ref val) = new_val {
                if let Some((child_id, parent_id)) = extract_edge(val) {
                    invalidation::on_edge_upsert(cache, scope, child_id, parent_id);
                } else if matches!(event.op, crate::event::types::WriteOp::Update)
                    && let Some(child_id) = val.get("id").and_then(|v| v.as_str())
                    && cache.get_parent(scope, child_id).is_some()
                {
                    invalidation::on_edge_delete(cache, scope, child_id);
                }
            }
        }
        crate::event::types::WriteOp::Delete => {
            let [resource_column, grantee_column, ..] = GRANT_ROW_COLUMNS;
            let [child_column, _] = EDGE_ROW_COLUMNS;
            let old_val = event.old_value.as_ref().and_then(|b| {
                crate::data::executor::response_codec::decode_body_plain_json(b).ok()
            });

            if is_permission_table
                && let Some(ref val) = old_val
                && let (Some(resource_id), Some(grantee)) = (
                    val.get(resource_column).and_then(|v| v.as_str()),
                    val.get(grantee_column).and_then(|v| v.as_str()),
                )
            {
                invalidation::on_grant_delete(cache, scope, resource_id, grantee);
            }
            if is_resource_graph
                && let Some(ref val) = old_val
                && let Some(child_id) = val.get(child_column).and_then(|v| v.as_str())
            {
                invalidation::on_edge_delete(cache, scope, child_id);
            }
        }
        crate::event::types::WriteOp::BulkInsert { .. }
        | crate::event::types::WriteOp::BulkDelete { .. } => {
            cache.progress_mut().mark_reload_needed();
            cache.bump_tenant_version(scope.tenant_id);
        }
        crate::event::types::WriteOp::Heartbeat | crate::event::types::WriteOp::Publish => {}
    }

    debug!(
        database_id = scope.database_id.as_u64(),
        tenant_id = scope.tenant_id,
        collection = %key.collection,
        "permission_tree: cache updated from a write event"
    );
}

/// The columns a governed collection's row holds its edge in: the resource,
/// then its parent.
pub const EDGE_ROW_COLUMNS: [&str; 2] = ["id", "parent_id"];

/// The columns a permission table's row holds a grant in: the resource, the
/// grantee, the level and the inheritance flag.
pub const GRANT_ROW_COLUMNS: [&str; 4] = ["resource_id", "grantee", "level", "inherited"];

/// Extract a `(child_id, parent_id)` edge from a governed collection's row.
pub(super) fn extract_edge(val: &serde_json::Value) -> Option<(&str, &str)> {
    let [child_column, parent_column] = EDGE_ROW_COLUMNS;
    Some((
        val.get(child_column)?.as_str()?,
        val.get(parent_column)?.as_str()?,
    ))
}

/// Extract a PermissionGrant from a JSON value (permission table row).
pub(super) fn extract_grant(val: &serde_json::Value) -> Option<PermissionGrant> {
    let [
        resource_column,
        grantee_column,
        level_column,
        inherited_column,
    ] = GRANT_ROW_COLUMNS;
    Some(PermissionGrant {
        resource_id: val.get(resource_column)?.as_str()?.to_owned(),
        grantee: val.get(grantee_column)?.as_str()?.to_owned(),
        level: val.get(level_column)?.as_str()?.to_owned(),
        inherited: val
            .get(inherited_column)
            .and_then(|v| v.as_bool())
            .unwrap_or(true),
    })
}

#[cfg(test)]
#[path = "event_handler_tests.rs"]
mod tests;
