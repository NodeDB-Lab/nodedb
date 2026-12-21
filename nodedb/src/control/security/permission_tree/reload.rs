// SPDX-License-Identifier: BUSL-1.1

//! Reload the permission cache from its source collections.
//!
//! A reload reads the emitted-event counter of every core, then scans every
//! governed collection and permission table on this node's own cores. A scan
//! runs on its core after every write whose event the counter already
//! counted, so the reloaded state covers each of those events. The reload
//! holds the cache's write lock throughout: the permission step waits, so no
//! event it applies falls between the counter read and the install.
//!
//! The scans read local state, never a leader's. The cache must match this
//! node's own apply position. The scans dispatch through the read-only local
//! path, never the write funnel.

use std::collections::{HashMap, HashSet};

use nodedb_types::TenantId;

use crate::control::local_dispatch::{LocalRead, dispatch_local_read, reject_data_plane_error};
use crate::control::state::SharedState;

use super::cache::{PermissionCache, TreeSource, TreeSourceKind};
use super::event_handler::{extract_edge, extract_grant};
use super::scope::TreeScope;
use super::types::PermissionGrant;

/// Edges and grants a reload read for one scope.
#[derive(Default)]
struct ScopeRows {
    edges: Vec<(String, String)>,
    grants: Vec<PermissionGrant>,
}

/// Reload every registered tree's sources, unless the cache already reflects
/// every event at or below `targets` (another reload got there first).
///
/// `targets` of `None` reloads unconditionally: no permission step runs, so
/// only a reload reflects writes.
pub async fn reload_all(state: &SharedState, targets: Option<&[u64]>) -> crate::Result<()> {
    let mut cache = state.permission_cache.write().await;
    if let Some(targets) = targets
        && cache.progress().caught_up(targets)
    {
        return Ok(());
    }
    reload_locked(state, &mut cache).await
}

/// Reload when the cache is stale: no reload covers the registered trees yet
/// (startup, or a tree definition changed), or a core lost an event.
///
/// Planning and the lease renewal call this. A writer waiting for its
/// acknowledgement never does: a stale cache is reloaded before the next
/// statement plans, and that reload reads the write.
pub async fn reload_if_stale(state: &SharedState) -> crate::Result<()> {
    // Checked under the read lock first: planning calls this for every
    // statement, and the write lock is needed only when the cache is stale.
    if !state.permission_cache.read().await.progress().is_stale() {
        return Ok(());
    }
    let mut cache = state.permission_cache.write().await;
    if !cache.progress().is_stale() {
        return Ok(());
    }
    reload_locked(state, &mut cache).await
}

/// Reload every registered tree's sources into `cache`, whose write lock the
/// caller holds.
///
/// A source that fails to scan is logged, recorded via `diag`, and omitted so
/// one broken or non-document source cannot stall healthy trees or block
/// unrelated statements. Because its rows are skipped, a failing source adds
/// no grants or edges (fail-closed) and any scope whose sources all fail is
/// dropped from the cache.
async fn reload_locked(state: &SharedState, cache: &mut PermissionCache) -> crate::Result<()> {
    let fence = &state.authorization_fence;
    // Read under the write lock: every event the permission step applied is
    // counted, and none it applies later can be.
    let emitted = fence.emitted_snapshot().unwrap_or_default();

    let mut rows: HashMap<TreeScope, ScopeRows> = HashMap::new();
    for source in cache.tree_sources() {
        let docs = match scan_source(state, &source).await {
            Ok(docs) => docs,
            Err(error) => {
                let kind_label = match source.kind {
                    TreeSourceKind::Hierarchy => "hierarchy",
                    TreeSourceKind::Grants => "grants",
                };
                tracing::error!(
                    database_id = source.key.scope.database_id.as_u64(),
                    tenant_id = source.key.scope.tenant_id,
                    collection = %source.key.collection,
                    source_kind = kind_label,
                    %error,
                    "permission_tree: source reload failed; isolating broken source"
                );
                crate::diag::permission_tree_source_reload_failed(
                    &error,
                    source.key.scope.database_id.as_u64(),
                    source.key.scope.tenant_id,
                    &source.key.collection,
                    kind_label,
                );
                continue;
            }
        };
        let scope = rows.entry(source.key.scope).or_default();
        match source.kind {
            TreeSourceKind::Hierarchy => scope.edges.extend(docs.iter().filter_map(|doc| {
                extract_edge(doc).map(|(child, parent)| (child.to_owned(), parent.to_owned()))
            })),
            TreeSourceKind::Grants => scope.grants.extend(docs.iter().filter_map(extract_grant)),
        }
    }
    cache.retain_scopes(&rows.keys().copied().collect::<HashSet<_>>());
    for (scope, loaded) in rows {
        cache.replace_scope_state(scope, &loaded.edges, &loaded.grants);
    }
    cache.progress_mut().install_reload(&emitted);
    fence.permission_applied().notify_waiters();
    Ok(())
}

/// Every row of one source collection, read on this node's own core.
///
/// A source that no longer exists holds no rows. A source that is not a
/// document collection cannot carry edges or grants, and refuses the reload:
/// planning with it silently grants or denies nothing.
async fn scan_source(
    state: &SharedState,
    source: &TreeSource,
) -> crate::Result<Vec<serde_json::Value>> {
    let key = &source.key;
    let database_id = key.scope.database_id;
    let catalog = state.credentials.catalog();
    let stored = catalog.get_collection(database_id, key.scope.tenant_id, &key.collection)?;
    let Some(stored) = stored.filter(|collection| collection.is_active) else {
        return Ok(Vec::new());
    };
    if !stored.collection_type.is_document() {
        return Err(crate::Error::FeatureNotSupported {
            detail: format!(
                "permission tree source '{}' is a {} collection; the hierarchy and the \
                 permission table must be document collections",
                key.collection, stored.collection_type
            ),
        });
    }

    // A read-only dispatch: a reload can run while a write waits for its
    // acknowledgement, and it must never issue a request through the write
    // path.
    let response = dispatch_local_read(
        state,
        TenantId::new(key.scope.tenant_id),
        database_id,
        key.vshard(),
        LocalRead::DocumentScan {
            collection: key.qualified(),
        },
    )
    .await?;
    reject_data_plane_error(&response)?;
    // A document scan answers `{id, data}` envelopes.
    Ok(crate::data::executor::response_codec::scan_rows_in_context(
        response.payload.as_bytes(),
        crate::data::executor::response_codec::RowContext::ScanEnvelope,
    )?
    .into_iter()
    .filter_map(|(_, body)| {
        crate::data::executor::response_codec::decode_body_plain_json(&body).ok()
    })
    .collect())
}

#[cfg(test)]
#[path = "reload_tests.rs"]
mod tests;
