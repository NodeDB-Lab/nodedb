// SPDX-License-Identifier: BUSL-1.1

//! Vector and full-text index write-path maintenance for KV collections.

use std::collections::HashMap;

use nodedb_fts::DocumentText;
use nodedb_types::{StorageKey, Surrogate, Value};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::handlers::point::apply_put::{
    VectorFieldInsert, field_dimension_mismatch,
};
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::row_shape::kv_row_to_doc;
use crate::data::executor::vector_string::floats_from_value;
use crate::engine::sparse::inverted::IndexDocScope;
use crate::types::{DatabaseId, TenantId};

pub(in crate::data::executor) use super::search_remove::kv_reap_ordinal;

/// Collection scope for KV search-index maintenance.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct KvSearchTarget<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
}

impl<'a> KvSearchTarget<'a> {
    pub(in crate::data::executor) const fn new(
        database_id: u64,
        tid: u64,
        collection: &'a str,
    ) -> Self {
        Self {
            database_id,
            tid,
            collection,
        }
    }
}

/// One live KV row ready to index into vector and FTS stores.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct KvSearchRow<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub surrogate: Surrogate,
    pub sys_from: i64,
}

/// Whether `key` names a collection-level or field-qualified vector index for
/// `(db, tenant, collection)`.
fn matches_collection_vector_key(
    key: &VectorIndexKey,
    db: DatabaseId,
    tenant: TenantId,
    collection: &str,
) -> bool {
    key.0 == db
        && key.1 == tenant
        && (key.2 == collection
            || (key.2.len() > collection.len() + 1
                && key.2.starts_with(collection)
                && key.2.as_bytes()[collection.len()] == b':'))
}

/// Extract declared FTS `(field, text)` pairs from a decoded KV object map.
fn extract_kv_fts_text(obj: &HashMap<String, Value>, text_fields: &[String]) -> DocumentText {
    let pairs = obj.iter().filter_map(|(name, val)| {
        if text_fields.binary_search(name).is_err() {
            return None;
        }
        val.as_str().map(|s| (name.clone(), s.to_owned()))
    });
    DocumentText::from_fields(pairs)
}

impl CoreLoop {
    /// Whether a KV mutation on `(database_id, tid, collection)` must maintain
    /// any registered vector index or declared FTS field.
    pub(in crate::data::executor) fn kv_needs_search_index(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> bool {
        if self.removal_touches_text(database_id, tid, collection) {
            return true;
        }
        if self.vector_params.is_empty()
            && self.index_configs.is_empty()
            && self.vector_collections.is_empty()
        {
            return false;
        }
        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        self.vector_params
            .keys()
            .chain(self.index_configs.keys())
            .chain(self.vector_collections.keys())
            .any(|key| matches_collection_vector_key(key, db, tenant, collection))
    }

    /// Return `(params_key, field_name)` for every registered vector index
    /// covering `collection`.
    ///
    /// Only fields with an active registration in `vector_params`,
    /// `index_configs`, or `vector_collections` are returned so KV collections
    /// without `CREATE VECTOR INDEX` never auto-materialize an index.
    pub(in crate::data::executor) fn kv_registered_vector_fields(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
    ) -> Vec<(VectorIndexKey, String)> {
        let db = DatabaseId::new(database_id);
        let tenant = TenantId::new(tid);
        let prefix = format!("{collection}:");
        let bare_key = (db, tenant, collection.to_string());

        let mut fields: Vec<(VectorIndexKey, String)> = Vec::new();
        let mut push_unique = |params_key: VectorIndexKey, field: String| {
            if !fields.iter().any(|(_, existing)| existing == &field) {
                fields.push((params_key, field));
            }
        };

        for key in self
            .vector_params
            .keys()
            .chain(self.index_configs.keys())
            .chain(self.vector_collections.keys())
        {
            if key.0 == db && key.1 == tenant && key.2.starts_with(&prefix) {
                let field = key.2[prefix.len()..].to_string();
                if !field.is_empty() {
                    push_unique(key.clone(), field);
                }
            }
        }
        if self.vector_params.contains_key(&bare_key)
            || self.index_configs.contains_key(&bare_key)
            || self.vector_collections.contains_key(&bare_key)
        {
            let resolved = self.resolve_engine_vector_field(database_id, tid, collection, "");
            push_unique(bare_key, resolved);
        }
        fields
    }

    /// Sync the currently stored KV row for `key` into vector and FTS indexes
    /// when `target` has any active search index.
    pub(in crate::data::executor) fn sync_kv_key_search(
        &mut self,
        target: KvSearchTarget<'_>,
        key: &[u8],
        undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return Ok(());
        }
        let Some(image) =
            self.kv_engine
                .stored_image(target.database_id, target.tid, target.collection, key)
        else {
            return Ok(());
        };
        self.index_kv_row_search(
            target,
            KvSearchRow {
                key,
                value: &image.value,
                surrogate: image.surrogate,
                sys_from: image.sys_from,
            },
            undo,
        )
    }

    /// Index one KV row into every declared FTS field and registered vector
    /// index for `target.collection`.
    ///
    /// Decodes `row.value` via `kv_row_to_doc`. If the bytes do not decode to
    /// an object map, skips vector and FTS indexing without failing the write.
    pub(in crate::data::executor) fn index_kv_row_search(
        &mut self,
        target: KvSearchTarget<'_>,
        row: KvSearchRow<'_>,
        mut undo: Option<&mut Vec<UndoEntry>>,
    ) -> crate::Result<()> {
        let KvSearchTarget {
            database_id,
            tid,
            collection,
        } = target;
        if row.surrogate == Surrogate::ZERO
            || !self.kv_needs_search_index(database_id, tid, collection)
        {
            return Ok(());
        }
        let Ok((_, mp)) = kv_row_to_doc(row.key, row.value) else {
            return Ok(());
        };
        let Ok(Value::Object(obj)) = decode_document_value(&mp) else {
            return Ok(());
        };

        let text_fields = self
            .declared_text_fields(database_id, tid, collection)
            .to_vec();
        let fts_active = !text_fields.is_empty()
            || self
                .inverted
                .has_open_rebuild(database_id, TenantId::new(tid), collection);
        if fts_active {
            if let Some(log) = undo.as_deref_mut() {
                log.extend(self.capture_fts_doc_undo(
                    DatabaseId::new(database_id),
                    tid,
                    collection,
                    row.surrogate,
                    None,
                    None,
                )?);
            }
            let doc_scope = IndexDocScope {
                database_id,
                tid: TenantId::new(tid),
                collection,
                surrogate: row.surrogate,
                ordinal: row.sys_from,
            };
            let txn = self.sparse.begin_write()?;
            if text_fields.is_empty() {
                self.inverted.remove_document_in_txn(&txn, doc_scope)?;
            } else {
                let doc_text = extract_kv_fts_text(&obj, &text_fields);
                self.inverted
                    .index_document_in_txn(&txn, doc_scope, &doc_text)?;
            }
            txn.commit().map_err(|e| crate::Error::Storage {
                engine: "inverted".into(),
                detail: format!("kv fts commit ({collection}): {e}"),
            })?;
        }

        let vector_fields = self.kv_registered_vector_fields(database_id, tid, collection);
        if vector_fields.is_empty() {
            return Ok(());
        }
        let mut inserted_keys: Vec<VectorIndexKey> = Vec::new();
        let mut local_undo: Vec<UndoEntry> = Vec::new();
        for (params_key, field_name) in &vector_fields {
            match self.index_kv_vector_field(
                target,
                &obj,
                row,
                (params_key, field_name.as_str()),
                &mut local_undo,
            ) {
                Ok(Some(store_key)) => inserted_keys.push(store_key),
                Ok(None) => {}
                Err(e) => {
                    if let Some(log) = undo.as_deref_mut() {
                        log.extend(local_undo);
                    } else {
                        let _ = self.undo_memory_effects(database_id, tid, local_undo);
                    }
                    return Err(e);
                }
            }
        }

        if let Some(log) = undo {
            log.extend(local_undo);
        }
        if !inserted_keys.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("vector", inserted_keys.len());
            if !self.recording_redo_undo() {
                for key in &inserted_keys {
                    self.settle_vector_collection(key);
                }
            }
        }
        Ok(())
    }

    /// The vector the decoded KV row `obj` holds for one registered field, or
    /// `None` when it holds none. The index write and the transaction stage
    /// both read a row's vectors here.
    ///
    /// # Errors
    ///
    /// A field that is no vector, and a vector whose width differs from the
    /// field's index, its declared `DIM` or its declared `VECTOR(n)` column.
    pub(in crate::data::executor) fn kv_vector_cell(
        &self,
        target: KvSearchTarget<'_>,
        obj: &HashMap<String, Value>,
        (params_key, field_name): (&VectorIndexKey, &str),
    ) -> crate::Result<Option<Vec<f32>>> {
        let KvSearchTarget {
            database_id,
            tid,
            collection,
        } = target;
        let Some(value) = obj.get(field_name) else {
            return Ok(None);
        };
        let Some(floats) = floats_from_value(collection, field_name, value)? else {
            return Ok(None);
        };
        let store_key = Self::vector_index_key(database_id, tid, collection, field_name);
        self.check_vector_width(&store_key, field_name, floats.len())?;
        if *params_key != store_key {
            self.check_vector_width(params_key, field_name, floats.len())?;
        }
        let declared_dim = self
            .strict_vector_fields(database_id, tid, collection)
            .into_iter()
            .find_map(|(name, dim)| (name == field_name).then_some(dim as usize))
            .or_else(|| {
                self.declared_schemaless_vector_dim(database_id, tid, collection, field_name)
            });
        if let Some(declared) = declared_dim
            && declared != floats.len()
        {
            return Err(field_dimension_mismatch(field_name, declared, floats.len()));
        }
        Ok(Some(floats))
    }

    /// Index or clear one registered vector field for a KV row, recording undo
    /// entries on `local_undo`.
    fn index_kv_vector_field(
        &mut self,
        target: KvSearchTarget<'_>,
        obj: &HashMap<String, Value>,
        row: KvSearchRow<'_>,
        field_spec: (&VectorIndexKey, &str),
        local_undo: &mut Vec<UndoEntry>,
    ) -> crate::Result<Option<VectorIndexKey>> {
        let KvSearchTarget {
            database_id,
            tid,
            collection,
        } = target;
        let (params_key, field_name) = field_spec;
        let storage_key = StorageKey::for_surrogate(row.surrogate);
        let Some(floats) = self.kv_vector_cell(target, obj, field_spec)? else {
            if let Some(prior) = self.remove_document_vector_index_field(
                database_id,
                tid,
                collection,
                field_name,
                storage_key,
                row.sys_from,
            ) {
                local_undo.push(prior.into_delete_undo());
            }
            return Ok(None);
        };

        let store_key = Self::vector_index_key(database_id, tid, collection, field_name);
        self.ensure_vector_collection_with_undo(&store_key, params_key, floats.len(), local_undo)?;
        let inserted = self.remove_then_insert_vector_field(
            VectorFieldInsert {
                database_id,
                tid,
                index_key: store_key.clone(),
                collection,
                field_name,
                storage_key,
                floats,
                sys_from: row.sys_from,
            },
            local_undo,
        )?;
        Ok(inserted.then_some(store_key))
    }

    /// Replay / committed-redo wrapper around [`Self::sync_kv_key_search`].
    pub(in crate::data::executor) fn sync_kv_key_search_replay(
        &mut self,
        target: KvSearchTarget<'_>,
        key: &[u8],
        record_lsn: u64,
    ) {
        if !self.kv_needs_search_index(target.database_id, target.tid, target.collection) {
            return;
        }
        let recording = self.recording_redo_undo();
        let mut undo = Vec::new();
        let res = self.sync_kv_key_search(target, key, recording.then_some(&mut undo));
        if recording {
            self.record_redo_undo(undo);
        }
        if let Err(e) = res {
            self.handle_kv_search_replay_error(target.collection, "search_index", record_lsn, e);
        }
    }

    pub(super) fn handle_kv_search_replay_error(
        &mut self,
        collection: &str,
        reason: &'static str,
        record_lsn: u64,
        error: crate::Error,
    ) {
        if !self.applying_committed_redo() && matches!(error, crate::Error::DataException { .. }) {
            tracing::warn!(
                core = self.core_id,
                %collection,
                record_lsn,
                error = %error,
                "kv WAL replay skipped invalid search index row"
            );
            return;
        }
        self.replay_record_unapplied("kv", reason, record_lsn, &error.to_string());
    }
}
