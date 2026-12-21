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
#[path = "put_tests.rs"]
mod tests;
