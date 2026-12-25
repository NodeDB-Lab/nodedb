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

use crate::data::executor::response_codec::decode_body_plain_json;
use crate::event::types::{RowId, WriteEvent, WriteOp};

use super::cache::PermissionCache;
use super::invalidation;
use super::scope::{TreeKey, TreeScope};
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
///
/// A graph edge write reaches the stream of the edge's collection, but it is
/// not a row of that collection: its image is the edge's properties. A
/// reload reads rows only, so an edge event changes nothing here. The row
/// that mirrors an implicit edge emits its own event.
fn apply_event(cache: &mut PermissionCache, event: &WriteEvent) {
    if matches!(event.row_id, RowId::Edge(_)) {
        return;
    }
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

    match event.op {
        WriteOp::Insert | WriteOp::Update | WriteOp::Delete => {
            let Some(images) = RowImages::of(event) else {
                mark_reload(cache, scope);
                return;
            };
            if is_permission_table {
                apply_grant_row(cache, scope, &images);
            }
            if is_resource_graph {
                apply_edge_row(cache, scope, &images);
            }
        }
        WriteOp::BulkInsert { .. } | WriteOp::BulkDelete { .. } => mark_reload(cache, scope),
        WriteOp::Heartbeat | WriteOp::Publish => {}
    }

    debug!(
        database_id = scope.database_id.as_u64(),
        tenant_id = scope.tenant_id,
        collection = %key.collection,
        "permission_tree: cache updated from a write event"
    );
}

/// Mark the cache for a reload and retire the tenant's cached plans. The
/// answer for every write whose effect the event does not carry in full.
fn mark_reload(cache: &mut PermissionCache, scope: TreeScope) {
    cache.progress_mut().mark_reload_needed();
    cache.bump_tenant_version(scope.tenant_id);
}

/// The row before and after one write, decoded from the event's images.
struct RowImages {
    old: Option<serde_json::Value>,
    new: Option<serde_json::Value>,
}

impl RowImages {
    /// `None` when the event does not carry every image its operation needs:
    /// an image that did not render or does not decode, an update without
    /// both images, an insert without the new one or a delete without the old
    /// one. Only a reload can tell what such a write changed.
    fn of(event: &WriteEvent) -> Option<Self> {
        if event.image_fault.is_some() {
            return None;
        }
        let images = Self {
            old: decode_image(event.old_value.as_deref())?,
            new: decode_image(event.new_value.as_deref())?,
        };
        let lacks_an_image = match event.op {
            WriteOp::Insert => images.new.is_none(),
            WriteOp::Delete => images.old.is_none(),
            WriteOp::Update => images.old.is_none() || images.new.is_none(),
            _ => false,
        };
        if lacks_an_image {
            return None;
        }
        Some(images)
    }
}

/// The decoded image. The outer `None` is an image that does not decode.
fn decode_image(bytes: Option<&[u8]>) -> Option<Option<serde_json::Value>> {
    match bytes {
        None => Some(None),
        Some(bytes) => decode_body_plain_json(bytes).ok().map(Some),
    }
}

/// Follow a permission-table row: drop the grant the old row gave when the
/// new row gives none or gives one under another (resource, grantee) key,
/// then store the grant the new row gives.
fn apply_grant_row(cache: &mut PermissionCache, scope: TreeScope, images: &RowImages) {
    let old = images.old.as_ref().and_then(extract_grant);
    let new = images.new.as_ref().and_then(extract_grant);
    if let Some(old) = old
        && !new
            .as_ref()
            .is_some_and(|new| new.resource_id == old.resource_id && new.grantee == old.grantee)
    {
        invalidation::on_grant_delete(cache, scope, &old.resource_id, &old.grantee);
    }
    if let Some(new) = new {
        invalidation::on_grant_upsert(cache, scope, &new);
    }
}

/// Follow a governed collection's row: drop the edge the old row gave when
/// the new row gives none or gives one for another `id`, then store the edge
/// the new row gives.
fn apply_edge_row(cache: &mut PermissionCache, scope: TreeScope, images: &RowImages) {
    let old = images.old.as_ref().and_then(extract_edge);
    let new = images.new.as_ref().and_then(extract_edge);
    if let Some((old_child, _)) = old
        && !new.is_some_and(|(new_child, _)| new_child == old_child)
    {
        invalidation::on_edge_delete(cache, scope, old_child);
    }
    if let Some((child, parent)) = new {
        invalidation::on_edge_upsert(cache, scope, child, parent);
    }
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
