// SPDX-License-Identifier: BUSL-1.1

//! Batch vector insert and node-id–based vector delete handlers.
//!
//! Extracted from `vector.rs` to keep file sizes within the 500-line limit.

use nodedb_types::Surrogate;
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_upsert::decode_payload_lowercased;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;
use nodedb_types::DatabaseId;

impl CoreLoop {
    /// Execute batch vector insert (always to the default/unnamed field).
    pub(in crate::data::executor) fn execute_vector_batch_insert(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        vectors: &[Vec<f32>],
        dim: usize,
        surrogates: &[Surrogate],
    ) -> Response {
        debug!(core = self.core_id, %collection, dim, count = vectors.len(), "vector batch insert");
        let database_id = task.request.database_id.as_u64();
        // A zero width would define the index, and every later vector would
        // fail against it.
        if dim == 0 {
            return self.response_error(
                task,
                ErrorCode::DataException {
                    detail: "vector dimension must be greater than zero".into(),
                },
            );
        }
        // Every vector is checked before any is inserted, so a dimension
        // refusal applies nothing.
        if let Some(bad) = vectors.iter().find(|vector| vector.len() != dim) {
            return self.response_error(task, super::vector::dimension_mismatch(dim, bad.len()));
        }
        // Every vector carries its own bound surrogate.
        if surrogates.len() != vectors.len() {
            return self.response_error(
                task,
                ErrorCode::RejectedPrevalidation {
                    reason: format!(
                        "vector batch into '{collection}' carries {} surrogates for {} vectors",
                        surrogates.len(),
                        vectors.len()
                    ),
                },
            );
        }
        if let Some(refusal) = surrogates.iter().find_map(|surrogate| {
            super::unbound_surrogate::refuse_unbound("vector", collection, *surrogate)
        }) {
            return self.response_error(task, refusal);
        }
        // Every vector holds `dim` floats, so one measure holds the batch to
        // the row image limit before any vector is inserted.
        if let Some(surrogate) = surrogates.first()
            && let Err(e) = crate::data::executor::row_image_native::check_vector_row(
                collection,
                || surrogate.as_u32().to_string(),
                "",
                dim,
                &std::collections::HashMap::new(),
                0,
            )
        {
            return self.response_error(task, e);
        }
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, "");
        // A committed-redo install seals once the whole record landed.
        let defer_seal = self.recording_redo_undo();
        let ordinal = self.bitemporal_ordinal();
        match self.get_or_create_vector_index(database_id, tid, collection, dim, "") {
            Ok(collection_ref) => {
                if let Err(e) = collection_ref.insert_batch_at(vectors, surrogates, ordinal) {
                    return self.response_error(task, crate::Error::from(e));
                }
                if !defer_seal {
                    self.settle_vector_collection(&index_key);
                }
                self.checkpoint_coordinator
                    .mark_dirty("vector", vectors.len());
                // Record this write per surrogate, so the newest-ordinal cache
                // commit validation reads holds this batch.
                for s in surrogates {
                    if let Err(e) = self.note_surrogate_write(task, tid, collection, s.as_u32()) {
                        return self.response_error(task, e);
                    }
                }
                if surrogates.is_empty()
                    && let Err(e) = self.note_collection_write(task, collection)
                {
                    return self.response_error(task, e);
                }
                match super::super::response_codec::encode_count("inserted", vectors.len()) {
                    Ok(bytes) => self.response_with_payload(task, bytes),
                    Err(e) => self.response_error(task, ErrorCode::from(e)),
                }
            }
            Err(err) => self.response_error(task, err),
        }
    }

    pub(in crate::data::executor) fn execute_vector_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        vector_id: u32,
    ) -> Response {
        debug!(core = self.core_id, %collection, vector_id, "vector delete");
        // Resolve the actual index key. An index on the unnamed vector field
        // (and data synced from NodeDB-Lite) keys on the bare collection.
        // A named field keys on `"{collection}:{field}"`. Try the bare key
        // first, then scan for a field-suffixed key under the same
        // (database, tenant, collection).
        let database_id = task.request.database_id.as_u64();
        let tenant = TenantId::new(tid);
        let db = DatabaseId::new(database_id);
        let plain_key = (db, tenant, collection.to_string());
        let prefix = format!("{collection}:");
        let resolved_key = if self.vector_collections.contains_key(&plain_key) {
            Some(plain_key)
        } else {
            self.vector_collections
                .keys()
                .find(|(d, t, c)| *d == db && *t == tenant && c.starts_with(&prefix))
                .cloned()
        };
        let Some(index_key) = resolved_key else {
            return self.response_error(task, ErrorCode::NotFound);
        };
        self.execute_vector_delete_at_key(task, tid, collection, index_key, vector_id)
    }

    /// Delete `vector_id` from the resolved vector `index_key`.
    pub(in crate::data::executor) fn execute_vector_delete_at_key(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        index_key: (DatabaseId, TenantId, String),
        vector_id: u32,
    ) -> Response {
        // Capture the surrogate before deletion so we can fetch the
        // payload row from the sparse store and update the bitmap. The
        // bitmap stores node-id -> field-value membership; without the
        // original field values we cannot remove the entries cleanly, so
        // a row that does not read or decode refuses the delete.
        let surrogate_opt = self
            .vector_collections
            .get(&index_key)
            .and_then(|c| c.get_surrogate(vector_id));

        if let Some(surrogate) = surrogate_opt {
            let row_key = nodedb_types::StorageKey::for_surrogate(surrogate);
            // The row at its current version, so a bitemporal collection's
            // payload entries leave too. A read or decode error refuses the
            // delete before anything is removed. A row that is gone has no
            // payload entries to remove.
            let fields = match self.current_row_body(
                task.request.database_id.as_u64(),
                tid,
                collection,
                &row_key,
            ) {
                Ok(Some(bytes)) => match decode_payload_lowercased(&bytes) {
                    Ok(fields) => Some(fields),
                    Err(e) => {
                        let detail = e.to_string();
                        crate::diag::vector_payload_undecodable(collection, &detail);
                        return self.response_error(
                            task,
                            ErrorCode::Internal {
                                detail: format!(
                                    "vector delete: payload of the row behind vector \
                                     {vector_id} in '{collection}' does not decode: {detail}"
                                ),
                            },
                        );
                    }
                },
                Ok(None) => None,
                Err(e) => return self.response_error(task, ErrorCode::from(e)),
            };
            if let Some(fields) = fields
                && let Some(coll) = self.vector_collections.get_mut(&index_key)
            {
                coll.payload.delete_row(vector_id, &fields);
            }
        }

        // The node ends at the delete's system time: a read at an earlier
        // cut still finds it.
        let ordinal = self.bitemporal_ordinal();
        let Some(collection_ref) = self.vector_collections.get_mut(&index_key) else {
            return self.response_error(task, ErrorCode::NotFound);
        };
        if collection_ref.end_at(vector_id, ordinal) {
            self.checkpoint_coordinator.mark_dirty("vector", 1);
            // `vector_id` is the internal HNSW node id, not the cross-engine
            // surrogate — recording it as a `KeyRepr::Surrogate` would be a
            // wrong identity in a different key space. The write records its
            // collection only.
            if let Err(e) = self.note_collection_write(task, collection) {
                return self.response_error(task, e);
            }
            self.response_ok(task)
        } else {
            self.response_error(task, ErrorCode::NotFound)
        }
    }
}

#[cfg(test)]
#[path = "vector_write_tests.rs"]
mod tests;
