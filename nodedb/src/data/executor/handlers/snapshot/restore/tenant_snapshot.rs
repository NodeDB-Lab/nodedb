// SPDX-License-Identifier: BUSL-1.1

//! Single dispatch entry point for a full-tenant snapshot restore, orchestrating
//! the per-engine install helpers in `engines.rs` across every engine.

use std::sync::Arc;

use tracing::info;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

use super::keys::parse_vector_snapshot_key;

impl CoreLoop {
    /// Restore a tenant's data across ALL engines from a snapshot.
    ///
    /// `documents_bytes` carries a MessagePack-serialized
    /// `TenantDataSnapshot` — the full per-tenant snapshot with
    /// documents, indexes, edges, vectors, KV, CRDT, and timeseries.
    pub(in crate::data::executor) fn execute_restore_tenant_snapshot(
        &mut self,
        task: &ExecutionTask,
        tenant_id: u64,
        snapshot_bytes: &[u8],
        replace_mode: bool,
        collections_to_clear: &[nodedb_physical::physical_plan::SnapshotClearTarget],
        group_vshards: &[u32],
    ) -> Response {
        info!(core = self.core_id, tenant_id, "restoring tenant snapshot");

        // A data-group install replaces the edges with an endpoint home in
        // the group, whatever collection homes them, and no other edge.
        let group_install = !group_vshards.is_empty();

        // Clear-then-install: drop stale state for the listed collections
        // before installing. Empty list = no-op.
        if let Err(code) = self.clear_install_targets(collections_to_clear, group_install) {
            return self.response_error(task, code);
        }

        let snap: crate::types::TenantDataSnapshot = match zerompk::from_msgpack(snapshot_bytes) {
            Ok(s) => s,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("malformed tenant snapshot: {e}"),
                    },
                );
            }
        };
        if let Err(code) = self.install_collection_records(&snap) {
            return self.response_error(task, code);
        }

        // Arrays: the group's vShards take the snapshot's cell versions.
        if let Err(e) = self.install_group_arrays(group_vshards, &snap.arrays) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("restore: array install failed: {e}"),
                },
            );
        }

        // Edges: the group's vShards take the snapshot's edge versions.
        let group_set: std::collections::HashSet<u32> = group_vshards.iter().copied().collect();
        // Node labels: the group's nodes take the snapshot's labels. Every
        // other label stays, and survives a CSR rebuild below.
        let group = group_install.then_some(&group_set);
        let kept_labels = self.held_node_labels(group);
        if let Err(e) = self.purge_group_node_label_versions(&group_set) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("restore: clearing the group's node labels failed: {e}"),
                },
            );
        }
        // A historical CSR can read a version the install replaces.
        self.historical_csr.clear();
        let edges_purged = match self.edge_store.purge_homed(&group_set) {
            Ok(purged) => purged,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("restore: clearing the group's edges failed: {e}"),
                    },
                );
            }
        };

        let (docs_written, indexes_written) = match self.restore_sparse(&snap) {
            Ok(written) => written,
            Err(e) => {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("restore: document install failed: {e}"),
                    },
                );
            }
        };
        // The snapshot carries no postings: index the restored rows' text.
        if let Err(e) = self.restore_text_index(&snap) {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("restore: full-text reindex failed: {e}"),
                },
            );
        }

        let edges_written: u64;
        let mut vectors_written = 0u64;
        let mut kv_written = 0u64;
        let mut crdt_written = 0u64;
        let mut crdt_constraints_written = 0u64;
        let mut ts_written = 0u64;

        {
            // Restore graph edges. Keys are the versioned form
            // `"{collection}\x00{src}\x00{label}\x00{dst}\x00{system_from:020}"`.
            // The plain sections take the tenant from context. The sections
            // of a merged Raft snapshot carry their own database and tenant:
            // the dispatch context is the default database and tenant 0.
            edges_written = match self.install_snapshot_edges(
                task.request.database_id.as_u64(),
                tenant_id,
                &snap,
            ) {
                Ok(versions) => versions,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("restore: edge install failed: {e}"),
                        },
                    );
                }
            };
            // Rebuild the CSR from the restored edges. A rebuild error fails
            // the whole restore. A stale CSR returns wrong traversal results
            // over the installed edges. The durable-section errors above fail
            // the restore for the same reason.
            let csr_rebuilt = edges_written > 0 || edges_purged > 0;
            if csr_rebuilt {
                match crate::engine::graph::csr::rebuild::rebuild_sharded_from_store(
                    &self.edge_store,
                    Arc::clone(&self.governor),
                ) {
                    Ok(rebuilt) => self.csr = rebuilt,
                    Err(e) => {
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!(
                                    "restore: CSR rebuild after edge install failed: {e}"
                                ),
                            },
                        );
                    }
                }
            }

            if let Err(e) =
                self.install_snapshot_node_labels(&kept_labels, csr_rebuilt, group, &snap)
            {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("restore: node label install failed: {e}"),
                    },
                );
            }

            // Restore vector_params: re-populate HnswParams before the vector
            // collection restore so `restore_vector_collection` finds real params
            // instead of falling back to `HnswParams::default()`.
            for (key, bytes) in &snap.vector_params {
                let params: crate::engine::vector::hnsw::HnswParams =
                    match zerompk::from_msgpack(bytes) {
                        Ok(p) => p,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!(
                                        "restore: vector params '{key}' do not decode: {e}"
                                    ),
                                },
                            );
                        }
                    };
                let (vp_db, vp_tid, coll_key) = match parse_vector_snapshot_key(key) {
                    Ok(parts) => parts,
                    Err(e) => return self.response_error(task, e),
                };
                let map_key = (
                    nodedb_types::DatabaseId::new(vp_db),
                    crate::types::TenantId::new(vp_tid),
                    coll_key.to_string(),
                );
                self.vector_params.insert(map_key, params);
            }

            // Restore index_configs: re-populate IndexConfig before the vector
            // collection restore so index routing uses the correct type.
            for (key, bytes) in &snap.index_configs {
                let cfg: crate::engine::vector::index_config::IndexConfig =
                    match zerompk::from_msgpack(bytes) {
                        Ok(c) => c,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!(
                                        "restore: vector index config '{key}' does not decode: {e}"
                                    ),
                                },
                            );
                        }
                    };
                let (ic_db, ic_tid, coll_key) = match parse_vector_snapshot_key(key) {
                    Ok(parts) => parts,
                    Err(e) => return self.response_error(task, e),
                };
                let map_key = (
                    nodedb_types::DatabaseId::new(ic_db),
                    crate::types::TenantId::new(ic_tid),
                    coll_key.to_string(),
                );
                self.index_configs.insert(map_key, cfg);
            }

            // Restore vector collections. Snapshot keys are
            // `"{db}:{tid}:{coll_key}"`, and `coll_key` can contain `:`.
            for (key, bytes) in &snap.vectors {
                let vectors: Vec<(u32, Vec<f32>, Option<nodedb_types::Surrogate>)> =
                    match zerompk::from_msgpack(bytes) {
                        Ok(v) => v,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!(
                                        "restore: vector collection '{key}' does not decode: {e}"
                                    ),
                                },
                            );
                        }
                    };
                let count = vectors.len() as u64;
                let (database_id, vector_tid, coll_key) = match parse_vector_snapshot_key(key) {
                    Ok(parts) => parts,
                    Err(e) => return self.response_error(task, e),
                };
                let multi_documents: std::collections::HashSet<nodedb_types::Surrogate> = snap
                    .vector_multi_documents
                    .iter()
                    .filter(|(members_key, _)| members_key == key)
                    .flat_map(|(_, documents)| documents.iter().copied())
                    .collect();
                let history = match super::index_images::vector_history_of(&snap, key) {
                    Ok(history) => history,
                    Err(e) => return self.response_error(task, e),
                };
                if let Err(e) = self.restore_vector_collection(super::engines::VectorInstall {
                    database_id,
                    tenant_id: vector_tid,
                    coll_key,
                    vectors,
                    multi_documents: &multi_documents,
                    history,
                    replace_mode,
                }) {
                    return self.response_error(task, e);
                }
                vectors_written += count;
            }

            // Sparse vector indexes and spatial R-trees, each with its history.
            if let Err(e) = self.install_index_images(&snap) {
                return self.response_error(task, e);
            }

            // Restore KV tables, each under the database and tenant its key names.
            for (table_key, bytes) in &snap.kv_tables {
                let table: crate::engine::kv::hash_table::KvSnapshotTable =
                    match zerompk::from_msgpack(bytes) {
                        Ok(e) => e,
                        Err(e) => {
                            return self.response_error(
                                task,
                                ErrorCode::Internal {
                                    detail: format!(
                                        "restore: KV table '{table_key}' does not decode: {e}"
                                    ),
                                },
                            );
                        }
                    };
                let count = table.rows.len() as u64;
                if let Err(e) = self.restore_kv_table(table_key, table) {
                    return self.response_error(task, e);
                }
                kv_written += count;
            }

            // Restore CRDT state per collection (tenant carried explicitly so
            // both the per-group Raft snapshot, whose merged blob dispatches
            // with tenant 0, and the per-tenant user RESTORE path route the same
            // way). Loro import is a monotonic CRDT merge, so no replace_mode
            // handling is needed: the snapshot is >= the follower's committed
            // state and the merge converges to the correct result.
            for (database_raw, tid_raw, collection, bytes) in &snap.crdt_state {
                if let Err(e) = self.restore_crdt_state(*database_raw, *tid_raw, collection, bytes)
                {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!(
                                "restore: CRDT state of '{collection}' (tenant {tid_raw}) failed: {e}"
                            ),
                        },
                    );
                }
                crdt_written += 1;
            }

            // Restore CRDT constraint state per collection: reconstructs the
            // validator's installed constraint set + `installed_constraint_version`
            // so a snapshot-installed follower does not come up empty and
            // retry-fence every peer delta on constrained collections.
            for entry in &snap.crdt_constraints {
                if let Err(e) = self.restore_crdt_constraints(
                    entry.database_id,
                    entry.tenant_id,
                    &entry.collection,
                    entry.version,
                    &entry.constraints,
                ) {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!(
                                "restore: CRDT constraints of '{}' (tenant {}) failed: {e}",
                                entry.collection, entry.tenant_id
                            ),
                        },
                    );
                }
                crdt_constraints_written += 1;
            }

            // Series catalogs first: every restored row then resolves its key
            // to the id it carries.
            for (key, bytes) in &snap.ts_series_catalogs {
                if let Err(e) = self.restore_ts_series_catalog(key, bytes, replace_mode) {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("restore: series catalog of {key} failed: {e}"),
                        },
                    );
                }
            }

            // Restore timeseries memtables and flush each to an on-disk segment
            // for durability. A flush failure is fatal to the whole restore —
            // consistent with how `restore_flushed_ts_segments` treats durability
            // errors — because partial restore with non-durable data is worse than
            // a clean failure the operator can retry.
            for (key, bytes) in &snap.timeseries {
                if let Err(e) = self.restore_timeseries(key, bytes) {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("restore: timeseries collection {key} failed: {e}"),
                        },
                    );
                }
                ts_written += 1;
            }

            // Restore flushed on-disk timeseries segments.
            if !snap.flushed_ts_segments.is_empty()
                && let Err(e) =
                    self.restore_flushed_ts_segments(&snap.flushed_ts_segments, replace_mode)
            {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("restore: flushed ts segment restore failed: {e}"),
                    },
                );
            }

            // The install replaced the rows every enabled last-value cache
            // of every installed scope was built from. A merged Raft snapshot
            // dispatches with the default database and tenant 0 while each
            // timeseries entry names its own database and tenant.
            let mut lvc_scopes = std::collections::BTreeSet::new();
            lvc_scopes.insert((
                task.request.database_id,
                crate::types::TenantId::new(tenant_id),
            ));
            for target in collections_to_clear {
                lvc_scopes.insert((
                    nodedb_types::DatabaseId::new(target.database_id),
                    crate::types::TenantId::new(target.tenant_id),
                ));
            }
            for key in snap
                .ts_series_catalogs
                .iter()
                .map(|(k, _)| k)
                .chain(snap.timeseries.iter().map(|(k, _)| k))
                .chain(snap.flushed_ts_segments.iter().map(|b| &b.collection_key))
            {
                let (db_id, tid, _) = match super::keys::parse_scoped_snapshot_key(key) {
                    Ok(parts) => parts,
                    Err(e) => return self.response_error(task, e),
                };
                lvc_scopes.insert((
                    nodedb_types::DatabaseId::new(db_id),
                    crate::types::TenantId::new(tid),
                ));
            }
            for (db_id, tid) in lvc_scopes {
                if let Err(e) = self.rebuild_last_value_caches_of(db_id, tid) {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("restore: last-value cache rebuild failed: {e}"),
                        },
                    );
                }
            }

            // Restore plain-columnar engines.
            if !snap.columnar_engines.is_empty()
                && let Err(e) = self.restore_columnar_engines(&snap.columnar_engines, replace_mode)
            {
                return self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("restore: columnar engine restore failed: {e}"),
                    },
                );
            }
        }

        // The install wrote no WAL record, so it is durable only once every
        // memory-only engine is checkpointed. A failed checkpoint fails the
        // install, so it is never acknowledged memory-only.
        if let Err(e) = self.persist_snapshot_install() {
            return self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("restore: checkpoint after the install failed: {e}"),
                },
            );
        }

        info!(
            tenant_id,
            docs_written,
            indexes_written,
            edges_written,
            vectors_written,
            kv_written,
            crdt_written,
            crdt_constraints_written,
            ts_written,
            flushed_ts_collections = snap.flushed_ts_segments.len(),
            columnar_engines = snap.columnar_engines.len(),
            "full tenant snapshot restored"
        );

        let result = serde_json::json!({
            "tenant_id": tenant_id,
            "documents_restored": docs_written,
            "indexes_restored": indexes_written,
            "edges_restored": edges_written,
            "vectors_restored": vectors_written,
            "kv_entries_restored": kv_written,
            "crdt_restored": crdt_written,
            "crdt_constraints_restored": crdt_constraints_written,
            "timeseries_restored": ts_written,
            "columnar_engines_restored": snap.columnar_engines.len(),
        });
        match crate::data::executor::response_codec::encode_json_as_msgpack(&result) {
            Ok(p) => self.response_with_payload(task, p),
            Err(e) => self.response_error(
                task,
                ErrorCode::Internal {
                    detail: format!("result serialization failed: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "tenant_snapshot_tests.rs"]
mod tests;
