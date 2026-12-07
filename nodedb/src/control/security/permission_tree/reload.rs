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
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Instant;

    use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::{CollectionType, DatabaseId, Lsn};

    use super::*;
    use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
    use crate::bridge::envelope::{ErrorCode, Payload, Response, Status};
    use crate::control::security::auth_fence::permission_view;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::permission_tree::resolver::accessible_resources;
    use crate::control::security::permission_tree::scope::TreeKey;
    use crate::control::security::permission_tree::types::{
        DEFAULT_DELETE_LEVEL, DEFAULT_LEVELS, DEFAULT_READ_LEVEL, DEFAULT_WRITE_LEVEL,
        PermissionTreeDef,
    };
    use crate::data::executor::response_codec::encode_raw_document_rows;
    use crate::wal::WalManager;

    fn test_tree_def(permission_table: &str) -> PermissionTreeDef {
        PermissionTreeDef {
            resource_column: "id".to_owned(),
            graph_index: "idx".to_owned(),
            permission_table: permission_table.to_owned(),
            levels: DEFAULT_LEVELS.iter().map(|s| (*s).to_owned()).collect(),
            read_level: DEFAULT_READ_LEVEL.to_owned(),
            write_level: DEFAULT_WRITE_LEVEL.to_owned(),
            delete_level: DEFAULT_DELETE_LEVEL.to_owned(),
        }
    }

    fn seed_collection(
        state: &SharedState,
        database_id: DatabaseId,
        tenant_id: u64,
        name: &str,
        collection_type: CollectionType,
    ) {
        let mut coll = StoredCollection::stamped_for_test(tenant_id, name, "admin");
        coll.database_id = database_id;
        coll.is_active = true;
        coll.collection_type = collection_type;
        state
            .credentials
            .catalog()
            .put_collection(database_id, &coll)
            .expect("put collection");
    }

    #[tokio::test]
    async fn reload_isolates_failing_tree_source_and_preserves_healthy_trees() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("reload-iso.wal")).expect("open wal"),
        );
        let (dispatcher, mut sides) = Dispatcher::new(1, 64);
        let side: CoreChannelDataSide = sides.pop().expect("data side");
        let state = SharedState::new(dispatcher, wal).expect("shared state");

        let tenant = TenantId::new(1);
        let tid = tenant.as_u64();
        let db1 = DatabaseId::DEFAULT;
        let db2 = DatabaseId::new(2);

        seed_collection(&state, db1, tid, "docs_ok", CollectionType::document());
        seed_collection(&state, db1, tid, "grants_ok", CollectionType::document());
        let kv_schema = StrictSchema::new(vec![
            ColumnDef::required("key", ColumnType::String).with_primary_key(),
        ])
        .expect("kv schema");
        seed_collection(
            &state,
            db1,
            tid,
            "docs_kv_bad",
            CollectionType::kv(kv_schema),
        );
        seed_collection(
            &state,
            db1,
            tid,
            "grants_kv_bad",
            CollectionType::document(),
        );
        seed_collection(&state, db2, tid, "docs_dp_bad", CollectionType::document());
        seed_collection(
            &state,
            db2,
            tid,
            "grants_dp_bad",
            CollectionType::document(),
        );

        let ok_key = TreeKey::new(db1, tid, "docs_ok");
        let ok_grants_key = ok_key.scope.collection("grants_ok");
        let kv_bad_key = TreeKey::new(db1, tid, "docs_kv_bad");
        let dp_bad_key = TreeKey::new(db2, tid, "docs_dp_bad");

        let ok_def = test_tree_def("grants_ok");
        let kv_bad_def = test_tree_def("grants_kv_bad");
        let dp_bad_def = test_tree_def("grants_dp_bad");

        {
            let mut cache = state.permission_cache.write().await;
            cache.register_tree_def(ok_key.clone(), ok_def.clone());
            cache.register_tree_def(kv_bad_key, kv_bad_def.clone());
            cache.register_tree_def(dp_bad_key.clone(), dp_bad_def.clone());
        }

        let ok_docs_payload = encode_raw_document_rows(&[(
            "child".to_owned(),
            nodedb_types::json_to_msgpack(&serde_json::json!({
                "id": "child",
                "parent_id": "d1"
            }))
            .expect("encode child"),
        )])
        .expect("encode ok docs");
        let ok_grants_payload = encode_raw_document_rows(&[(
            "g1".to_owned(),
            nodedb_types::json_to_msgpack(&serde_json::json!({
                "resource_id": "d1",
                "grantee": "alice",
                "level": "viewer",
                "inherited": false
            }))
            .expect("encode grant"),
        )])
        .expect("encode ok grants");

        let ok_docs_q = ok_key.qualified().as_str().to_owned();
        let ok_grants_q = ok_grants_key.qualified().as_str().to_owned();
        let dp_bad_q = dp_bad_key.qualified().as_str().to_owned();

        let stop = Arc::new(AtomicBool::new(false));
        let stop_flag = Arc::clone(&stop);
        let state_responder = Arc::clone(&state);
        let responder = tokio::spawn(async move {
            let mut side = side;
            let deadline = Instant::now() + std::time::Duration::from_secs(5);
            while !stop_flag.load(Ordering::Relaxed) && Instant::now() < deadline {
                if let Ok(req) = side.request_rx.try_pop() {
                    let reply = match &req.inner.plan {
                        PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                            if collection.as_str() == ok_docs_q =>
                        {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Ok,
                                attempt: 1,
                                partial: false,
                                payload: Payload::from_vec(ok_docs_payload.clone()),
                                watermark_lsn: Lsn::ZERO,
                                error_code: None,
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                            }
                        }
                        PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                            if collection.as_str() == ok_grants_q =>
                        {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Ok,
                                attempt: 1,
                                partial: false,
                                payload: Payload::from_vec(ok_grants_payload.clone()),
                                watermark_lsn: Lsn::ZERO,
                                error_code: None,
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                            }
                        }
                        PhysicalPlan::Document(DocumentOp::Scan { collection, .. })
                            if collection.as_str() == dp_bad_q =>
                        {
                            Response {
                                request_id: req.inner.request_id,
                                status: Status::Error,
                                attempt: 1,
                                partial: false,
                                payload: Payload::empty(),
                                watermark_lsn: Lsn::ZERO,
                                error_code: Some(Box::new(ErrorCode::Internal {
                                    detail: "simulated corrupt tree source".into(),
                                })),
                                stage_vote: None,
                                read_vshards: crate::types::ReadShards::new(),
                                write_set: Vec::new(),
                            }
                        }
                        _ => Response {
                            request_id: req.inner.request_id,
                            status: Status::Ok,
                            attempt: 1,
                            partial: false,
                            payload: Payload::empty(),
                            watermark_lsn: Lsn::ZERO,
                            error_code: None,
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                        },
                    };
                    side.response_tx
                        .try_push(BridgeResponse { inner: reply })
                        .expect("response queue has space");
                }
                state_responder.poll_and_route_responses();
                tokio::task::yield_now().await;
            }
        });

        reload_all(&state, None)
            .await
            .expect("broken source must be isolated without failing reload");

        stop.store(true, Ordering::Relaxed);
        responder.await.expect("responder finishes");

        let cache = permission_view(&state, tenant)
            .await
            .expect("permission_view proceeds once reload clears staleness");
        assert!(!cache.progress().is_stale());

        let mut visible =
            accessible_resources(&cache, &ok_def, ok_key.scope, "alice", &[], "viewer");
        visible.sort();
        assert_eq!(visible, vec!["child", "d1"]);

        assert!(
            accessible_resources(
                &cache,
                &dp_bad_def,
                dp_bad_key.scope,
                "alice",
                &[],
                "viewer"
            )
            .is_empty()
        );
    }
}
