// SPDX-License-Identifier: BUSL-1.1

//! `VectorOp::DirectUpdate`: rewrite rows of a vector-primary collection.
//!
//! Per targeted surrogate: the payload patch is merged into the stored
//! sidecar, the write policy decides the merged image, then the row is
//! rewritten. A new vector rebuilds the HNSW node under the same surrogate.
//! A payload-only update keeps the node and moves its bitmap entries.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{ReturningSpec, UpdateValue, VectorWriteTargets};
use nodedb_types::{RlsWriteCheck, StorageKey, Surrogate, Value};
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::task::ExecutionTask;

use super::returning_rows::{VectorRowColumns, vector_stored_rows_payload};
use super::rls_write_gate;
use super::upsert::apply_on_conflict_updates;
use super::vector_direct_row::{
    VectorDirectIndexSpec, VectorDirectRowWrite, VectorIndexKey, VectorSidecarRow, encode_sidecar,
};

/// Parameters for [`CoreLoop::execute_vector_direct_update`].
pub(in crate::data::executor) struct VectorDirectUpdateParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub targets: &'a VectorWriteTargets,
    pub new_vector: Option<&'a [f32]>,
    pub payload_patch: &'a [(String, UpdateValue)],
    pub quantization: nodedb_types::VectorQuantization,
    pub storage_dtype: nodedb_types::VectorStorageDtype,
    pub payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
    /// When `Some`, project each row's stored post-image instead of a count.
    pub returning: Option<&'a ReturningSpec>,
    /// Read policy bounding which rows may be shown back.
    pub rls_filters: &'a [u8],
    /// Write policy decided against each row's merged post-image.
    pub rls_write_check: &'a RlsWriteCheck,
}

/// The statement-wide inputs one row's payload merge reads.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct VectorPayloadPatch<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub payload_patch: &'a [(String, UpdateValue)],
    pub rls_write_check: &'a RlsWriteCheck,
}

/// The rows an update wrote, with the sidecar bytes each one now holds.
struct VectorUpdatedRows<'a> {
    database_id: u64,
    tid: u64,
    collection: &'a str,
    field: &'a str,
    written: &'a [(StorageKey, Vec<u8>)],
}

/// One row's planned rewrite: the surrogate, the merged payload, the sidecar
/// bytes it encodes to, and the sidecar bytes it replaces.
pub(in crate::data::executor) struct VectorPlannedRow {
    pub surrogate: Surrogate,
    pub fields: HashMap<String, Value>,
    pub sidecar: Vec<u8>,
    /// The stored sidecar the merge read — the resolve pass ships it as the
    /// mutation's drift check.
    pub old_sidecar: Vec<u8>,
}

/// Merge the patch into the row's current sidecar (`stored`, as the writer
/// currently sees it: base storage for a live write, base ∪ overlay for a
/// staged one) and decide the write policy on the result. The one merge
/// every `UPDATE` path runs, so a live and a staged update agree.
pub(in crate::data::executor) fn merge_vector_direct_update_row(
    patch: &VectorPayloadPatch<'_>,
    surrogate: Surrogate,
    stored: VectorSidecarRow,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<VectorPlannedRow, ErrorCode> {
    let VectorPayloadPatch {
        database_id: _,
        tid,
        collection,
        field,
        payload_patch,
        rls_write_check,
    } = *patch;
    let VectorSidecarRow {
        fields,
        bytes: old_sidecar,
    } = stored;
    let excluded = Value::Object(HashMap::new());
    let merged =
        match apply_on_conflict_updates(Value::Object(fields), &excluded, payload_patch, crs)? {
            Value::Object(map) => map,
            other => {
                return Err(ErrorCode::Internal {
                    detail: format!(
                        "UPDATE on '{collection}' produced a non-object row: {other:?}"
                    ),
                });
            }
        };
    let image = Value::Object(merged.clone());
    rls_write_gate::admit_document_value(rls_write_check, &image, tid, collection, crs)?;
    // The vector column never lives in the sidecar.
    let fields: HashMap<String, Value> = merged
        .into_iter()
        .filter(|(k, _)| !k.eq_ignore_ascii_case(field))
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect();
    let sidecar = encode_sidecar(&fields)?;
    Ok(VectorPlannedRow {
        surrogate,
        fields,
        sidecar,
        old_sidecar,
    })
}

impl CoreLoop {
    /// Handle `VectorOp::DirectUpdate`.
    pub(in crate::data::executor) fn execute_vector_direct_update(
        &mut self,
        params: VectorDirectUpdateParams<'_>,
    ) -> Response {
        let VectorDirectUpdateParams {
            task,
            tid,
            collection,
            field,
            targets,
            new_vector,
            payload_patch,
            quantization,
            storage_dtype,
            payload_indexes,
            returning,
            rls_filters,
            rls_write_check,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            %field,
            re_embed = new_vector.is_some(),
            "vector direct update"
        );
        let database_id = task.request.database_id.as_u64();
        let identity_column = self.identity_column(database_id, tid, collection);

        // No index means no row was ever written: nothing to rewrite.
        let probe_key = CoreLoop::vector_index_key(database_id, tid, collection, field);
        let columns = VectorRowColumns {
            identity: &identity_column,
            vector: field,
        };
        if !self.vector_collections.contains_key(&probe_key) {
            if let Some(spec) = returning {
                return self.vector_stored_returning_response(
                    task,
                    spec,
                    rls_filters,
                    columns,
                    &[],
                );
            }
            return self.response_affected(task, 0);
        }
        // A re-embed must fit the index the rows live in.
        let index_key = match new_vector {
            Some(vector) => match self.vector_direct_index(
                task,
                tid,
                &VectorDirectIndexSpec {
                    collection,
                    field,
                    dim: vector.len(),
                    quantization,
                    storage_dtype,
                    payload_indexes,
                },
            ) {
                Ok(key) => key,
                Err(e) => return self.response_error(task, e),
            },
            None => probe_key,
        };

        let surrogates: Vec<Surrogate> =
            match self.resolve_vector_direct_targets(database_id, tid, collection, targets) {
                Ok(s) => s
                    .into_iter()
                    .filter(|s| self.vector_direct_node(&index_key, *s).is_some())
                    .collect(),
                Err(e) => return self.response_error(task, e),
            };

        // Every post-image is computed and decided before the first row is
        // written, so one rejected row leaves the statement without effect.
        let patch = VectorPayloadPatch {
            database_id,
            tid,
            collection,
            field,
            payload_patch,
            rls_write_check,
        };
        let mut planned: Vec<VectorPlannedRow> = Vec::with_capacity(surrogates.len());
        for surrogate in surrogates {
            match self.plan_vector_direct_update_row(&patch, surrogate) {
                Ok(Some(row)) => planned.push(row),
                Ok(None) => {}
                Err(e) => return self.response_error(task, e),
            }
        }

        let check_key = (
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        for row in &planned {
            let row_identity = StorageKey::for_surrogate(row.surrogate).to_identity();
            if let Err(e) =
                self.check_vector_constraints(&check_key, &row.fields, Some(&row_identity))
            {
                return self.response_error(task, e);
            }
        }

        // Every post-image is held to the row image limit before the first
        // row is written.
        if let Err(e) =
            self.check_vector_update_rows(&index_key, collection, field, new_vector, &planned)
        {
            return self.response_error(task, e);
        }

        // A name with no vShard here is refused before the first row changes.
        if let Err(e) = collection_vshard(task.request.database_id, collection) {
            return self.response_error(task, e);
        }
        // A write error puts every row back, so the statement leaves no effect
        // then either.
        let mut written: Vec<(StorageKey, Vec<u8>)> = Vec::with_capacity(planned.len());
        let mut undo_log = Vec::with_capacity(planned.len());
        for row in planned {
            if let Err(e) = self.rewrite_vector_direct_row(
                &index_key,
                tid,
                collection,
                &row,
                new_vector,
                &mut undo_log,
            ) {
                return self.undo_vector_direct_write(task, tid, undo_log, e);
            }
            written.push((StorageKey::for_surrogate(row.surrogate), row.sidecar));
        }
        // The answer is built while the rows can still be put back.
        let returned = match returning {
            Some(spec) => {
                let rows = VectorUpdatedRows {
                    database_id,
                    tid,
                    collection,
                    field,
                    written: &written,
                };
                match self.vector_updated_rows_payload(spec, rls_filters, columns, rows) {
                    Ok(payload) => Some(payload),
                    Err(e) => return self.undo_vector_direct_write(task, tid, undo_log, e),
                }
            }
            None => None,
        };
        if !written.is_empty() {
            let touched: Vec<Surrogate> = written.iter().map(|(k, _)| k.surrogate()).collect();
            if let Err(e) =
                self.settle_vector_direct_write(task, &index_key, tid, collection, &touched)
            {
                return self.response_error(task, e);
            }
        }

        if let Some(payload) = returned {
            return self.response_with_payload(task, payload);
        }
        self.response_affected(task, written.len() as u64)
    }

    /// The `RETURNING` payload of the rows an update wrote. Each row's vector
    /// is the one its node now carries.
    fn vector_updated_rows_payload(
        &self,
        spec: &ReturningSpec,
        rls_filters: &[u8],
        columns: VectorRowColumns<'_>,
        rows: VectorUpdatedRows<'_>,
    ) -> Result<Vec<u8>, ErrorCode> {
        crate::fail_point_err!(
            self.fail_scope,
            "vector_direct::update_returning",
            |detail: String| ErrorCode::Internal { detail }
        );
        let vectors = rows
            .written
            .iter()
            .map(|(key, _)| {
                self.committed_primary_vector(
                    rows.database_id,
                    rows.tid,
                    rows.collection,
                    rows.field,
                    key.surrogate(),
                )
            })
            .collect::<crate::Result<Vec<Vec<f32>>>>()
            .map_err(ErrorCode::from)?;
        let stored: Vec<(&StorageKey, &[u8], &[f32])> = rows
            .written
            .iter()
            .zip(&vectors)
            .map(|((key, bytes), vector)| (key, bytes.as_slice(), vector.as_slice()))
            .collect();
        vector_stored_rows_payload(spec, rls_filters, columns, &stored, &self.crs_context())
            .map_err(ErrorCode::from)
    }

    /// Merge the patch into `surrogate`'s stored sidecar: read the base row,
    /// then [`merge_vector_direct_update_row`]. `None` when the sidecar is
    /// gone.
    pub(in crate::data::executor) fn plan_vector_direct_update_row(
        &self,
        patch: &VectorPayloadPatch<'_>,
        surrogate: Surrogate,
    ) -> Result<Option<VectorPlannedRow>, ErrorCode> {
        let Some(stored) =
            self.vector_sidecar_row(patch.database_id, patch.tid, patch.collection, surrogate)?
        else {
            return Ok(None);
        };
        merge_vector_direct_update_row(patch, surrogate, stored, &self.crs_context()).map(Some)
    }

    /// Refuse an update whose planned post-image in `planned` is over the
    /// row image limit. A row keeps its stored vector unless `new_vector`
    /// re-embeds it.
    pub(in crate::data::executor) fn check_vector_update_rows(
        &self,
        index_key: &VectorIndexKey,
        collection: &str,
        field: &str,
        new_vector: Option<&[f32]>,
        planned: &[VectorPlannedRow],
    ) -> crate::Result<()> {
        let dim = new_vector.map(<[f32]>::len).unwrap_or_else(|| {
            self.vector_collections
                .get(index_key)
                .map_or(0, |collection| collection.dim())
        });
        planned.iter().try_for_each(|row| {
            crate::data::executor::row_image_native::check_vector_row(
                collection,
                || row.surrogate.as_u32().to_string(),
                field,
                dim,
                &row.fields,
                row.sidecar.len(),
            )
        })
    }

    /// Rewrite one row. With `new_vector` the old row is removed and a fresh
    /// node bound under the same surrogate; without it the node stays and
    /// only the bitmap entries and sidecar move.
    pub(in crate::data::executor) fn apply_vector_direct_update_row(
        &mut self,
        index_key: &VectorIndexKey,
        tid: u64,
        collection: &str,
        row: &VectorPlannedRow,
        new_vector: Option<&[f32]>,
    ) -> Result<(), ErrorCode> {
        let database_id = index_key.0.as_u64();
        if let Some(vector) = new_vector {
            return self.write_vector_direct_row(VectorDirectRowWrite {
                index_key,
                tid,
                collection,
                surrogate: row.surrogate,
                vector,
                fields: &row.fields,
                sidecar: &row.sidecar,
            });
        }
        let Some(node_id) = self.vector_direct_node(index_key, row.surrogate) else {
            return Ok(());
        };
        let old = self
            .vector_sidecar_row(database_id, tid, collection, row.surrogate)?
            .map(|r| r.fields)
            .unwrap_or_default();
        let Some(coll) = self.vector_collections.get_mut(index_key) else {
            return Err(ErrorCode::Internal {
                detail: format!("vector index for '{collection}' vanished during an update"),
            });
        };
        coll.payload.delete_row(node_id, &old);
        coll.payload.insert_row(node_id, &row.fields);
        let key = StorageKey::for_surrogate(row.surrogate);
        let sys_from = self
            .row_version_ordinal(database_id, tid, collection, &key)
            .map_err(ErrorCode::from)?;
        let written = self
            .sparse
            .put(database_id, tid, collection, &key, &row.sidecar, sys_from);
        if let Err(e) = written {
            // Put the bitmap entries back so the index still describes the
            // sidecar that is actually stored.
            if let Some(coll) = self.vector_collections.get_mut(index_key) {
                coll.payload.delete_row(node_id, &row.fields);
                coll.payload.insert_row(node_id, &old);
            }
            return Err(ErrorCode::Internal {
                detail: format!("vector-primary payload sparse write failed: {e}"),
            });
        }
        self.doc_cache
            .invalidate(database_id, tid, collection, &key);
        self.invalidate_aggregate_cache_for_collection(database_id, tid, collection);
        self.sync_vector_direct_fts(
            database_id,
            tid,
            collection,
            row.surrogate,
            &row.sidecar,
            sys_from,
        )?;
        Ok(())
    }
}

#[path = "vector_direct_update_undo.rs"]
mod undo;
