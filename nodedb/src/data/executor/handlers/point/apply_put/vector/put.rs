// SPDX-License-Identifier: BUSL-1.1

//! Index a document's vectors into their HNSW collections on a point put.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::vector_string::floats_from_value;

use super::fields::DEFAULT_VECTOR_FIELD;
use super::types::{VectorFieldInsert, VectorIndexPutParams};

/// A document vector field whose width differs from its index: the
/// caller's data error, SQLSTATE `22000`, naming the field.
pub(in crate::data::executor) fn field_dimension_mismatch(
    field_name: &str,
    expected: usize,
    got: usize,
) -> crate::Error {
    crate::Error::DataException {
        detail: format!(
            "{field_name}: {}",
            nodedb_vector::error::VectorError::DimensionMismatch { expected, got }
        ),
    }
}

impl CoreLoop {
    /// HNSW vector indexing side-effect: index declared strict-schema
    /// `Vector(dim)` columns, or (schemaless) fields matched by registered
    /// `vector_params` and declared `VECTOR(n)` columns, into the
    /// corresponding `VectorCollection`.
    ///
    /// Pushes an undo entry onto `undo` for each in-memory mutation as it
    /// makes it: a vector index it creates, the prior node it soft-deletes,
    /// and the node it inserts. The entries cover every mutation that ran,
    /// also when a later field fails. Returns how many nodes it inserted.
    /// Each inserted
    /// vector is also recorded in `vector_doc_map` keyed by the hex surrogate
    /// row key, so `apply_point_delete` can soft-delete it when the owning
    /// document is removed (closing the vector-orphan leak).
    /// `wal_lsn` is the WAL LSN of the document write driving this indexing
    /// (`0` when unassigned). It advances each touched collection's checkpoint
    /// watermark so a later vector checkpoint records that this document's
    /// embedding is already indexed; on WAL replay the same value gates a
    /// straddling-segment record — a field whose collection already absorbed
    /// this LSN is skipped rather than re-appended as a duplicate HNSW node.
    ///
    /// Fails when a vector's width disagrees with the index it would land in —
    /// the width declared by `CREATE VECTOR INDEX ... DIM <n>`, the width of a
    /// declared `VECTOR(n)` column, or the width an already-materialized index
    /// carries. The write is refused rather than the field skipped: a
    /// document that silently loses its
    /// embedding is indistinguishable, at query time, from one that was never
    /// similar to anything.
    pub(in crate::data::executor) fn apply_point_put_vector_indexes(
        &mut self,
        params: VectorIndexPutParams<'_>,
        undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<usize> {
        let VectorIndexPutParams {
            database_id,
            tid,
            collection,
            storage_key,
            value,
            wal_lsn,
            sys_from,
            replaces_row,
        } = params;
        let mut inserted: Vec<VectorIndexKey> = Vec::new();
        // The vector fields this body carries. Every other vector field of
        // the row ends at `sys_from` below.
        let mut present: Vec<String> = Vec::new();

        // Vector index: if the strict schema declares Vector(dim) columns,
        // extract float arrays and insert into HNSW so KNN search works.
        let vector_fields = self.strict_vector_fields(database_id, tid, collection);

        if !vector_fields.is_empty() {
            // Decode from MessagePack (internal format) — not JSON.
            if let Ok(ndb_val) = crate::data::executor::doc_format::decode_document_value(value)
                && let nodedb_types::Value::Object(ref obj) = ndb_val
            {
                for (field_name, dim) in &vector_fields {
                    let floats = match obj.get(field_name) {
                        Some(v) => match floats_from_value(collection, field_name, v)? {
                            Some(f) => f,
                            None => continue,
                        },
                        None => continue,
                    };
                    present.push(field_name.clone());
                    let index_key =
                        Self::vector_index_key(database_id, tid, collection, field_name);
                    self.check_vector_width(&index_key, field_name, floats.len())?;
                    if floats.len() != *dim as usize {
                        return Err(field_dimension_mismatch(
                            field_name,
                            *dim as usize,
                            floats.len(),
                        ));
                    }
                    // Skip a record the restored vector checkpoint holds. Its
                    // stamp names only records applied before the checkpoint,
                    // all of them replayed before the core serves a request,
                    // so a live write is never named.
                    let skip = wal_lsn != 0 && self.vector_replay_skips(wal_lsn);
                    self.ensure_vector_collection_with_undo(
                        &index_key,
                        &index_key,
                        *dim as usize,
                        undo,
                    )?;
                    if skip {
                        continue;
                    }
                    if self.remove_then_insert_vector_field(
                        VectorFieldInsert {
                            database_id,
                            tid,
                            index_key: index_key.clone(),
                            collection,
                            field_name,
                            storage_key,
                            floats,
                            sys_from,
                        },
                        undo,
                    )? {
                        inserted.push(index_key);
                    }
                }
            }
        }

        // Schemaless vector indexing: if no strict schema but vector_params exist
        // for this collection, extract matching fields and index them.
        if vector_fields.is_empty() {
            // Named-field keys have the shape `(DatabaseId, TenantId, "{collection}:{field}")`.
            // The bare (no-field) key is `(DatabaseId, TenantId, "{collection}")`.
            let db_key = nodedb_types::DatabaseId::new(database_id);
            let tid_key = crate::types::TenantId::new(tid);
            let field_prefix = format!("{collection}:");
            let bare_key = (db_key, tid_key, collection.to_string());
            let field_names = self.schemaless_vector_field_names(database_id, tid, collection);

            // Each field name maps back to its `vector_params` map key: the
            // field-qualified key (if one was registered), the bare key for
            // the default "embedding" field, or the field-qualified key of a
            // declared column with no registration (default parameters).
            let schemaless_keys: Vec<(
                (nodedb_types::DatabaseId, crate::types::TenantId, String),
                String,
            )> = field_names
                .into_iter()
                .map(|field| {
                    let qualified = (db_key, tid_key, format!("{field_prefix}{field}"));
                    let params_key = if self.vector_params.contains_key(&qualified)
                        || field != DEFAULT_VECTOR_FIELD
                    {
                        qualified
                    } else {
                        bare_key.clone()
                    };
                    (params_key, field)
                })
                .collect();

            if !schemaless_keys.is_empty()
                && let Ok(ndb_val) = crate::data::executor::doc_format::decode_document_value(value)
                && let nodedb_types::Value::Object(ref obj) = ndb_val
            {
                for (params_key, field_name) in &schemaless_keys {
                    let floats = match obj.get(field_name) {
                        Some(v) => match floats_from_value(collection, field_name, v)? {
                            Some(f) => f,
                            None => continue,
                        },
                        None => continue,
                    };
                    present.push(field_name.clone());
                    // Use field-qualified key so search can find it.
                    let store_key =
                        Self::vector_index_key(database_id, tid, collection, field_name);
                    self.check_vector_width(&store_key, field_name, floats.len())?;
                    // `CREATE VECTOR INDEX ... DIM n` with no field registers the
                    // width under the bare collection key, which is `params_key`
                    // for the default field. The first write has no index yet,
                    // so only this key holds the declared width.
                    self.check_declared_width(params_key, field_name, floats.len())?;
                    // A declared `VECTOR(n)` column refuses another width, as
                    // a strict schema's vector column does.
                    if let Some(declared) = self.declared_schemaless_vector_dim(
                        database_id,
                        tid,
                        collection,
                        field_name,
                    ) && declared != floats.len()
                    {
                        return Err(field_dimension_mismatch(field_name, declared, floats.len()));
                    }
                    let dim = floats.len();
                    // Same stamp gate as the strict arm above.
                    let skip = wal_lsn != 0 && self.vector_replay_skips(wal_lsn);
                    self.ensure_vector_collection_with_undo(&store_key, params_key, dim, undo)?;
                    if skip {
                        continue;
                    }
                    if self.remove_then_insert_vector_field(
                        VectorFieldInsert {
                            database_id,
                            tid,
                            index_key: store_key.clone(),
                            collection,
                            field_name,
                            storage_key,
                            floats,
                            sys_from,
                        },
                        undo,
                    )? {
                        inserted.push(store_key);
                    }
                }
            }
        }

        // A vector field the body no longer carries ends at the row version's
        // system time, as a replaced one does, when the write replaces a
        // stored row. A first insert keeps a node a direct vector write bound
        // to the row. A record the restored vector checkpoint holds changes
        // nothing.
        if replaces_row && !(wal_lsn != 0 && self.vector_replay_skips(wal_lsn)) {
            for field in self.document_vector_field_names(database_id, tid, collection) {
                if present.contains(&field) {
                    continue;
                }
                if let Some(prior) = self.remove_document_vector_index_field(
                    database_id,
                    tid,
                    collection,
                    &field,
                    storage_key,
                    sys_from,
                ) {
                    undo.push(prior.into_delete_undo());
                }
            }
        }

        // A full growing segment seals and queues its HNSW build, and an IVF-PQ
        // collection at its threshold trains. A committed-redo install settles
        // once the whole record landed, so a rollback finds its inserts in the
        // growing segment.
        if !self.recording_redo_undo() {
            for index_key in &inserted {
                self.settle_vector_collection(index_key);
            }
        }
        Ok(inserted.len())
    }

    /// `ensure_vector_collection`, plus an undo entry when the call creates
    /// the index.
    pub(in crate::data::executor) fn ensure_vector_collection_with_undo(
        &mut self,
        index_key: &VectorIndexKey,
        config_key: &VectorIndexKey,
        dim: usize,
        undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<()> {
        let created = !self.vector_collections.contains_key(index_key);
        self.ensure_vector_collection(index_key, config_key, dim)?;
        if created {
            undo.push(UndoEntry::VectorCollectionCreated {
                index_key: index_key.clone(),
            });
        }
        Ok(())
    }

    /// Reject a vector whose width differs from the width declared under `key`.
    /// A key with no declaration, or a declared width of 0, accepts any width.
    fn check_declared_width(
        &self,
        key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        field_name: &str,
        got: usize,
    ) -> crate::Result<()> {
        match self.declared_dims.get(key) {
            Some(&declared) if declared != 0 && declared != got => {
                Err(field_dimension_mismatch(field_name, declared, got))
            }
            _ => Ok(()),
        }
    }

    /// Reject a vector whose width disagrees with the index it targets.
    ///
    /// Checks the width declared at `CREATE VECTOR INDEX ... DIM <n>` before
    /// the index has materialized, then the width the materialized index
    /// actually carries. Both matter: the first write would otherwise define
    /// the width and silently supersede the declaration.
    pub(in crate::data::executor) fn check_vector_width(
        &self,
        index_key: &(nodedb_types::DatabaseId, crate::types::TenantId, String),
        field_name: &str,
        got: usize,
    ) -> crate::Result<()> {
        self.check_declared_width(index_key, field_name, got)?;
        if let Some(existing) = self.vector_collections.get(index_key)
            && existing.dim() != got
        {
            return Err(field_dimension_mismatch(field_name, existing.dim(), got));
        }
        Ok(())
    }

    /// Shared tail of `apply_point_put_vector_indexes`'s strict and
    /// schemaless arms, once each has resolved its own `index_key` and
    /// extracted `floats` for `field_name`. Ends this field's prior node for
    /// the surrogate at the row version's `sys_from`, then inserts the new
    /// one there, so a current search scores the new embedding only and a
    /// read at an earlier cut scores the old one. Per-field (not whole-doc)
    /// so a sibling vector field's just-inserted node is never clobbered.
    /// The end is a no-op on a genuine first insert.
    ///
    /// Binds the vector node to the document's global surrogate so
    /// cross-engine identity holds: a search hit resolves back to this row's
    /// surrogate (and thus its user PK at the response boundary) instead of
    /// leaking a headless local node id. Returns `Ok(false)` if `index_key`'s
    /// `VectorCollection` was somehow absent (defensive — it was just
    /// populated via `entry().or_insert_with()` by the caller), and the
    /// collection's typed error when the vector does not fit it.
    ///
    /// Pushes the removal's undo entry for the prior node it ends
    /// (`DeleteVector` for a recorded node, `DisplacedVector` for an
    /// unrecorded node bound to the surrogate), and an `InsertVector` entry
    /// for the node it inserts.
    pub(in crate::data::executor) fn remove_then_insert_vector_field(
        &mut self,
        params: VectorFieldInsert<'_>,
        undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<bool> {
        let VectorFieldInsert {
            database_id,
            tid,
            index_key,
            collection,
            field_name,
            storage_key,
            floats,
            sys_from,
        } = params;
        if let Some(prior) = self.remove_document_vector_index_field(
            database_id,
            tid,
            collection,
            field_name,
            storage_key,
            sys_from,
        ) {
            undo.push(prior.into_delete_undo());
        }
        let Some(coll) = self.vector_collections.get_mut(&index_key) else {
            return Ok(false);
        };
        // The removal above ended the node bound to the surrogate, a direct
        // vector write's node included, so `insert_at` displaces nothing.
        let surrogate = storage_key.surrogate();
        let vector_id = coll.insert_at(floats, surrogate, sys_from)?;
        self.vector_doc_map.insert(
            (
                index_key.0,
                index_key.1,
                collection.to_string(),
                field_name.to_string(),
                storage_key,
            ),
            vector_id,
        );
        undo.push(UndoEntry::InsertVector {
            index_key,
            vector_id,
            collection: collection.to_string(),
            field: field_name.to_string(),
            doc_id: Some(storage_key),
        });
        Ok(true)
    }
}

/// Vector side-effect tests for the point-put path.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
    use nodedb_types::{Surrogate, Value};

    /// Holds the bridge endpoints + tempdir alive for the core's lifetime.
    /// The tests drive `apply_point_put_vector_indexes` directly and never
    /// tick the event loop, so the far ends are unused — they just must not
    /// be dropped.
    struct CoreHarness {
        core: CoreLoop,
        _req_tx: Producer<BridgeRequest>,
        _resp_rx: Consumer<BridgeResponse>,
        _dir: tempfile::TempDir,
    }

    fn make_core() -> CoreHarness {
        let dir = tempfile::tempdir().expect("tempdir");
        let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
        let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                req_rx,
                resp_tx,
                dir.path(),
                std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open core");
        CoreHarness {
            core,
            _req_tx: req_tx,
            _resp_rx: resp_rx,
            _dir: dir,
        }
    }

    /// Register a bare (default-"embedding") schemaless vector field so the put
    /// path's schemaless indexing branch fires for it.
    fn register_bare_field(core: &mut CoreLoop, db_id: u64, tid: u64, collection: &str) {
        core.vector_params.insert(
            (
                nodedb_types::DatabaseId::new(db_id),
                crate::types::TenantId::new(tid),
                collection.to_string(),
            ),
            crate::engine::vector::hnsw::HnswParams::default(),
        );
    }

    /// Register a named schemaless vector field (`{collection}:{field}`).
    fn register_named_field(
        core: &mut CoreLoop,
        db_id: u64,
        tid: u64,
        collection: &str,
        field: &str,
    ) {
        core.vector_params.insert(
            (
                nodedb_types::DatabaseId::new(db_id),
                crate::types::TenantId::new(tid),
                format!("{collection}:{field}"),
            ),
            crate::engine::vector::hnsw::HnswParams::default(),
        );
    }

    /// A schemaless document body carrying the named vector fields.
    fn doc_with_vectors(fields: &[(&str, &[f32])]) -> Vec<u8> {
        let mut obj = std::collections::HashMap::new();
        for (name, vector) in fields {
            obj.insert(
                (*name).to_string(),
                Value::Array(vector.iter().map(|f| Value::Float(*f as f64)).collect()),
            );
        }
        nodedb_types::value_to_msgpack(&Value::Object(obj)).expect("encode doc")
    }

    fn live_count(core: &CoreLoop, db_id: u64, tid: u64, collection: &str, field: &str) -> usize {
        let key = CoreLoop::vector_index_key(db_id, tid, collection, field);
        core.vector_collections
            .get(&key)
            .map(|c| c.live_count())
            .unwrap_or(0)
    }

    fn physical_len(core: &CoreLoop, db_id: u64, tid: u64, collection: &str, field: &str) -> usize {
        let key = CoreLoop::vector_index_key(db_id, tid, collection, field);
        core.vector_collections
            .get(&key)
            .map(|c| c.len())
            .unwrap_or(0)
    }

    /// Regression for the latent HNSW duplicate-node bug: a second `PointPut`
    /// for the same surrogate — a live overwrite, or a replayed duplicate WAL
    /// record — must replace the surrogate's prior vector node rather than
    /// append a second one that keeps scoring in KNN forever.
    #[test]
    fn second_put_for_same_surrogate_replaces_not_duplicates_vector_node() {
        let mut harness = make_core();
        let core = &mut harness.core;

        let db_id = 0u64;
        let tid = 1u64;
        let collection = "docs";
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

        register_bare_field(core, db_id, tid, collection);

        let first = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &first,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept this fixture");

        let second = doc_with_vectors(&[("embedding", &[0.0, 1.0, 0.0])]);
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &second,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept this fixture");

        assert_eq!(
            physical_len(core, db_id, tid, collection, "embedding"),
            2,
            "both puts must have physically indexed (guards against a silent no-op false pass)"
        );
        assert_eq!(
            live_count(core, db_id, tid, collection, "embedding"),
            1,
            "second put for the same surrogate must replace the prior node, not append a duplicate"
        );
    }

    /// Regression for the multi-vector-field case: a single put of a document
    /// carrying TWO vector fields must leave exactly one live node in EACH
    /// field's index. A whole-doc remove-before-insert inside the per-field
    /// loop would delete the first field's just-inserted node while processing
    /// the second, wiping every field but the last — breaking MetaEmbed /
    /// ColBERT multi-vector collections on every put.
    #[test]
    fn single_put_with_two_vector_fields_keeps_one_live_node_each() {
        let mut harness = make_core();
        let core = &mut harness.core;

        let db_id = 0u64;
        let tid = 1u64;
        let collection = "docs";
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

        register_named_field(core, db_id, tid, collection, "embedding");
        register_named_field(core, db_id, tid, collection, "title_vec");

        let doc = doc_with_vectors(&[
            ("embedding", &[1.0, 0.0, 0.0]),
            ("title_vec", &[0.0, 1.0, 0.0, 0.0]),
        ]);
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &doc,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept this fixture");

        assert_eq!(
            live_count(core, db_id, tid, collection, "embedding"),
            1,
            "the `embedding` field must keep its live node — not be wiped by the sibling field's put"
        );
        assert_eq!(
            live_count(core, db_id, tid, collection, "title_vec"),
            1,
            "the `title_vec` field must have exactly one live node"
        );
    }

    /// A vector write over an indexed row replaces the node the document put
    /// recorded. Deleting the row must remove the node that replaced it, or
    /// the deleted row's vector keeps scoring in searches.
    #[test]
    fn deleting_a_row_removes_the_node_a_vector_write_bound_to_it() {
        let mut harness = make_core();
        let core = &mut harness.core;
        let (db_id, tid, collection) = (0u64, 1u64, "docs");
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
        register_bare_field(core, db_id, tid, collection);

        let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &doc,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept this fixture");
        let key = CoreLoop::vector_index_key(db_id, tid, collection, "embedding");
        core.vector_collections
            .get_mut(&key)
            .expect("collection")
            .insert_with_surrogate(vec![0.0, 1.0, 0.0], surrogate)
            .expect("vector write");
        assert_eq!(live_count(core, db_id, tid, collection, "embedding"), 1);

        let removed = core.remove_document_vector_indexes(db_id, tid, collection, storage_key, 2);
        assert_eq!(removed.len(), 1);
        assert_eq!(
            live_count(core, db_id, tid, collection, "embedding"),
            0,
            "the node bound to the deleted row must be gone"
        );
    }

    /// A put over a row whose surrogate binds a node no `vector_doc_map`
    /// entry records displaces that node. Reversing the put's undo entries
    /// brings the node and its binding back.
    #[test]
    fn undoing_a_put_restores_a_displaced_unrecorded_node() {
        let mut harness = make_core();
        let core = &mut harness.core;
        let (db_id, tid, collection) = (0u64, 1u64, "docs");
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
        register_bare_field(core, db_id, tid, collection);

        // A direct vector write binds a node to the surrogate. It records no
        // `vector_doc_map` entry.
        let key = CoreLoop::vector_index_key(db_id, tid, collection, "embedding");
        core.ensure_vector_collection(&key, &key, 3)
            .expect("vector index");
        let direct = core
            .vector_collections
            .get_mut(&key)
            .expect("collection")
            .insert_with_surrogate(vec![0.0, 1.0, 0.0], surrogate)
            .expect("vector write");

        let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
        let mut undo = Vec::new();
        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &doc,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut undo,
        )
        .expect("vector indexing must accept this fixture");
        assert_eq!(live_count(core, db_id, tid, collection, "embedding"), 1);
        assert_ne!(
            core.vector_collections
                .get(&key)
                .and_then(|c| c.local_for_surrogate(surrogate)),
            Some(direct),
            "the put must bind its own node"
        );

        core.undo_memory_effects(db_id, tid, undo)
            .expect("the put's entries reverse");

        let coll = core.vector_collections.get(&key).expect("collection stays");
        assert_eq!(coll.live_count(), 1, "only the displaced node is live");
        assert_eq!(
            coll.local_for_surrogate(surrogate),
            Some(direct),
            "the displaced node is bound to the surrogate again"
        );
        assert!(
            core.vector_doc_map.is_empty(),
            "the put's `vector_doc_map` entry is gone, and none existed before"
        );
    }

    /// A schemaless vector arriving as an SQL string literal must be parsed
    /// and indexed like an `ARRAY[...]` literal.
    ///
    /// `INSERT ... VALUES ('id', '[0.1, 0.2, ...]')` carries the vector as a
    /// text literal — the planner's `SqlValue::String` — which decodes to
    /// `Value::String` in the document body. The put path parses it through
    /// the same grammar as the strict UPDATE coerce path, so the document is
    /// indexed and the durable-store rebuild finds it.
    #[test]
    fn json_string_embedding_is_indexed_not_silently_dropped() {
        let mut harness = make_core();
        let core = &mut harness.core;

        let db_id = 0u64;
        let tid = 1u64;
        let collection = "docs";
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

        register_bare_field(core, db_id, tid, collection);

        // Embedding arrives as a JSON-array string literal, the shape the
        // planner's SqlValue::String produces.
        let body =
            nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([(
                "embedding".to_string(),
                Value::String("[0.1, 0.2, 0.3]".to_string()),
            )])))
            .expect("encode doc");

        core.apply_point_put_vector_indexes(
            VectorIndexPutParams {
                database_id: db_id,
                tid,
                collection,
                storage_key,
                value: &body,
                wal_lsn: 0,
                sys_from: 1,
                replaces_row: true,
            },
            &mut Vec::new(),
        )
        .expect("vector indexing must accept a JSON-string embedding");

        assert_eq!(
            live_count(core, db_id, tid, collection, "embedding"),
            1,
            "a JSON-string embedding must be indexed, not silently dropped"
        );
    }

    /// A malformed JSON-string embedding must reject the put — a document
    /// that silently loses its embedding is indistinguishable from one that
    /// never had one.
    #[test]
    fn malformed_json_string_embedding_rejects_the_put() {
        let mut harness = make_core();
        let core = &mut harness.core;

        let db_id = 0u64;
        let tid = 1u64;
        let collection = "docs";
        let surrogate = Surrogate::new(1);
        let storage_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);

        register_bare_field(core, db_id, tid, collection);

        for bad in ["not-json", "7", "[0.1, \"bad\"]", "{}", "[nan]"] {
            let body =
                nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([
                    ("embedding".to_string(), Value::String(bad.to_string())),
                ])))
                .expect("encode doc");

            let res = core.apply_point_put_vector_indexes(
                VectorIndexPutParams {
                    database_id: db_id,
                    tid,
                    collection,
                    storage_key,
                    value: &body,
                    wal_lsn: 0,
                    sys_from: 1,
                    replaces_row: true,
                },
                &mut Vec::new(),
            );

            assert!(
                matches!(res, Err(crate::Error::DataException { .. })),
                "malformed embedding '{bad}' must reject the put"
            );
            assert_eq!(
                live_count(core, db_id, tid, collection, "embedding"),
                0,
                "malformed embedding '{bad}' must not be indexed"
            );
        }
    }

    /// A document put the restored vector checkpoint's stamp names is not
    /// indexed again on replay; one it does not name is indexed.
    #[test]
    fn a_put_the_vector_stamp_names_is_not_indexed_again() {
        let mut harness = make_core();
        let core = &mut harness.core;
        let (db_id, tid, collection) = (0u64, 1u64, "docs");
        register_bare_field(core, db_id, tid, collection);
        core.floors
            .replay_floors
            .vector
            .set(crate::types::replay_stamp::ReplayStamp {
                prefix: 5,
                applied_above: vec![crate::types::replay_stamp::LsnRange { start: 10, end: 10 }],
            });

        for (surrogate, wal_lsn) in [(1, 10), (2, 7)] {
            let storage_key = crate::engine::document::store::StorageKey::for_surrogate(
                Surrogate::new(surrogate),
            );
            let doc = doc_with_vectors(&[("embedding", &[1.0, 0.0, 0.0])]);
            core.apply_point_put_vector_indexes(
                VectorIndexPutParams {
                    database_id: db_id,
                    tid,
                    collection,
                    storage_key,
                    value: &doc,
                    wal_lsn,
                    sys_from: i64::try_from(wal_lsn).unwrap_or(i64::MAX),
                    replaces_row: true,
                },
                &mut Vec::new(),
            )
            .expect("vector indexing must accept this fixture");
        }
        assert_eq!(
            physical_len(core, db_id, tid, collection, "embedding"),
            1,
            "the put at lsn 10 is held by the checkpoint; the in-flight put at lsn 7 is indexed"
        );
    }
}
