// SPDX-License-Identifier: BUSL-1.1

//! Insert-family handler for vector-primary collections:
//! `VectorOp::DirectInsert`, `DirectInsertIfAbsent`, and `DirectUpsert`.
//!
//! Bypasses MessagePack document encoding. The Control Plane serialised the
//! non-vector columns into `payload`; this handler decides the row's
//! existence per `intent`, then stores the vector in HNSW, the bitmap
//! entries, and the payload sidecar through the shared row primitives.
//!
//! Ordering per row:
//!   1. Resolve the index (dimension and dtype checked).
//!   2. Decode `payload` and probe the surrogate.
//!   3. Apply the intent: refuse, skip, replace, or patch.
//!   4. Write the row (replacing any existing node and sidecar).
//!
//! A failed sidecar write rolls the new node back, so no partial row lands.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{UpdateValue, VectorDirectWriteIntent};
use nodedb_types::{RlsWriteCheck, Surrogate, Value};
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::task::ExecutionTask;

use super::returning_rows::VectorRowColumns;
use super::rls_write_gate;
use super::upsert::apply_on_conflict_updates;
use super::vector_direct_row::{
    VectorDirectIndexSpec, VectorDirectRowWrite, VectorSidecarRow, encode_sidecar,
};

/// Decode MessagePack payload bytes into `HashMap<String, Value>` and
/// lower-case all field names so bitmap inserts agree with SELECT
/// pre-filters regardless of caller capitalisation.
pub(in crate::data::executor) fn decode_payload_lowercased(
    bytes: &[u8],
) -> Result<HashMap<String, Value>, zerompk::Error> {
    zerompk::from_msgpack::<HashMap<String, Value>>(bytes).map(|m| {
        m.into_iter()
            .map(|(k, v)| (k.to_ascii_lowercase(), v))
            .collect()
    })
}

/// Parameters for [`CoreLoop::execute_vector_direct_upsert`].
pub(in crate::data::executor) struct VectorDirectUpsertParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub surrogate: Surrogate,
    pub vector: &'a [f32],
    pub payload: &'a [u8],
    pub quantization: nodedb_types::VectorQuantization,
    pub storage_dtype: nodedb_types::VectorStorageDtype,
    pub payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
    /// What an existing surrogate means for this row.
    pub intent: VectorDirectWriteIntent,
    /// `ON CONFLICT DO UPDATE SET` patch applied to the stored payload when
    /// the surrogate exists. Empty means whole-row replace.
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    /// Write policy for the patched post-image. Read only on the patch path;
    /// every other image was decided on the Control Plane.
    pub rls_write_check: &'a RlsWriteCheck,
    /// Projection for a `RETURNING` clause, when the statement carried one.
    /// WAL replay and replication build this op with no client session behind
    /// them, so they leave it `None`.
    pub returning: Option<&'a nodedb_physical::physical_plan::ReturningSpec>,
    /// Compiled row-level-security READ predicate gating the row `returning`
    /// emits — a separate gate from the write admission the Control Plane
    /// already applied to `payload`.
    pub rls_filters: &'a [u8],
}

/// The statement-wide inputs one row's `ON CONFLICT DO UPDATE SET` merge
/// reads.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct VectorUpsertPatch<'a> {
    pub database_id: u64,
    pub tid: u64,
    pub collection: &'a str,
    pub field: &'a str,
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub rls_write_check: &'a RlsWriteCheck,
}

/// One row's planned conflict patch: the merged, lower-cased payload and
/// the stored sidecar it replaces.
pub(in crate::data::executor) struct VectorPlannedUpsert {
    pub fields: HashMap<String, Value>,
    /// The stored sidecar the merge read; `None` when the bound node had no
    /// sidecar row behind it.
    pub old_sidecar: Option<Vec<u8>>,
}

/// Merge the conflict patch into the row's current sidecar (`stored`, as
/// the writer currently sees it: base storage for a live write, base ∪
/// overlay for a staged one), with the proposed `fields` as `EXCLUDED`, and
/// decide the write policy on the result. The merged image is what the
/// policy decides, since it exists nowhere before this point. The one merge
/// every upsert path runs, so a live and a staged `ON CONFLICT` agree.
pub(in crate::data::executor) fn merge_vector_upsert_patch(
    patch: &VectorUpsertPatch<'_>,
    stored: Option<VectorSidecarRow>,
    fields: HashMap<String, Value>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<VectorPlannedUpsert, ErrorCode> {
    let VectorUpsertPatch {
        database_id: _,
        tid,
        collection,
        field,
        on_conflict_updates,
        rls_write_check,
    } = *patch;
    let (stored, old_sidecar) = match stored {
        Some(row) => (row.fields, Some(row.bytes)),
        None => (HashMap::new(), None),
    };
    // Assignments see the stored row; `EXCLUDED.col` reads the proposed one.
    let merged = match apply_on_conflict_updates(
        Value::Object(stored),
        &Value::Object(fields),
        on_conflict_updates,
        crs,
    )? {
        Value::Object(map) => map,
        other => {
            return Err(ErrorCode::Internal {
                detail: format!(
                    "ON CONFLICT merge on '{collection}' produced a non-object row: {other:?}"
                ),
            });
        }
    };
    let image = Value::Object(merged.clone());
    rls_write_gate::admit_document_value(rls_write_check, &image, tid, collection, crs)?;
    // The vector column never lives in the sidecar: the proposed row's
    // vector replaces the stored node whatever the patch names, so an
    // assignment to it is dropped from the payload.
    let fields = merged
        .into_iter()
        .filter(|(k, _)| !k.eq_ignore_ascii_case(field))
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect();
    Ok(VectorPlannedUpsert {
        fields,
        old_sidecar,
    })
}

impl CoreLoop {
    /// Merge the conflict patch into `surrogate`'s stored sidecar: read the
    /// base row, then [`merge_vector_upsert_patch`].
    pub(in crate::data::executor) fn plan_vector_upsert_patch(
        &self,
        patch: &VectorUpsertPatch<'_>,
        surrogate: Surrogate,
        fields: HashMap<String, Value>,
    ) -> Result<VectorPlannedUpsert, ErrorCode> {
        let stored =
            self.vector_sidecar_row(patch.database_id, patch.tid, patch.collection, surrogate)?;
        merge_vector_upsert_patch(patch, stored, fields, &self.crs_context())
    }

    /// Handle `VectorOp::DirectInsert` / `DirectInsertIfAbsent` /
    /// `DirectUpsert`.
    pub(in crate::data::executor) fn execute_vector_direct_upsert(
        &mut self,
        params: VectorDirectUpsertParams<'_>,
    ) -> Response {
        let VectorDirectUpsertParams {
            task,
            tid,
            collection,
            field,
            surrogate,
            vector,
            payload,
            quantization,
            storage_dtype,
            payload_indexes,
            intent,
            on_conflict_updates,
            rls_write_check,
            returning,
            rls_filters,
        } = params;
        debug!(
            core = self.core_id,
            %collection,
            %field,
            dim = vector.len(),
            ?intent,
            "vector direct write"
        );
        let database_id = task.request.database_id.as_u64();
        let identity_column = self.identity_column(database_id, tid, collection);

        let index_key = match self.vector_direct_index(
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
        };

        // Empty slice → empty map (the row carried no non-vector column).
        // Field names are lower-cased so the bitmap insert and the SELECT
        // pre-filter agree regardless of how the SQL caller capitalized them.
        let mut fields: HashMap<String, Value> = if payload.is_empty() {
            HashMap::new()
        } else {
            match decode_payload_lowercased(payload) {
                Ok(m) => m,
                Err(e) => {
                    return self.response_error(
                        task,
                        ErrorCode::Internal {
                            detail: format!("payload decode error: {e}"),
                        },
                    );
                }
            }
        };

        let existing = self.vector_direct_node(&index_key, surrogate).is_some();
        match intent {
            VectorDirectWriteIntent::Insert if existing => {
                return self.response_error(
                    task,
                    crate::Error::RejectedConstraint {
                        collection: collection.to_string(),
                        constraint: "unique".to_string(),
                        detail: format!(
                            "duplicate key value violates primary-key uniqueness on \
                             '{collection}'"
                        ),
                    },
                );
            }
            VectorDirectWriteIntent::InsertIfAbsent if existing => {
                // `ON CONFLICT DO NOTHING`: nothing is written, so the count is
                // 0 and a `RETURNING` clause has no post-image to project.
                if let Some(spec) = returning {
                    return self.vector_stored_returning_response(
                        task,
                        spec,
                        rls_filters,
                        VectorRowColumns {
                            identity: &identity_column,
                            vector: field,
                        },
                        &[],
                    );
                }
                return self.response_affected(task, 0);
            }
            VectorDirectWriteIntent::Upsert if existing && !on_conflict_updates.is_empty() => {
                let patch = VectorUpsertPatch {
                    database_id,
                    tid,
                    collection,
                    field,
                    on_conflict_updates,
                    rls_write_check,
                };
                fields = match self.plan_vector_upsert_patch(&patch, surrogate, fields) {
                    Ok(planned) => planned.fields,
                    Err(e) => return self.response_error(task, e),
                };
            }
            VectorDirectWriteIntent::Insert
            | VectorDirectWriteIntent::InsertIfAbsent
            | VectorDirectWriteIntent::Upsert => {}
        }
        let check_key = (
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tid),
            collection.to_string(),
        );
        let row_identity = nodedb_types::StorageKey::for_surrogate(surrogate).to_identity();
        if let Err(e) = self.check_vector_constraints(&check_key, &fields, Some(&row_identity)) {
            return self.response_error(task, e);
        }

        // The sidecar is written UNCONDITIONALLY, including for a row whose
        // statement supplied only the vector: the sparse row is what makes the
        // row scannable at all. An empty tagged map is the honest sidecar for
        // "no non-vector columns".
        let sidecar = match encode_sidecar(&fields) {
            Ok(bytes) => bytes,
            Err(e) => return self.response_error(task, e),
        };
        // The row, a patched one included, is held to the row image limit
        // before the stored row is removed.
        if let Err(e) = crate::data::executor::row_image_native::check_vector_row(
            collection,
            || surrogate.as_u32().to_string(),
            field,
            vector.len(),
            &fields,
            sidecar.len(),
        ) {
            return self.response_error(task, e);
        }

        // A name with no vShard here is refused before the first row changes.
        if let Err(e) = collection_vshard(task.request.database_id, collection) {
            return self.response_error(task, e);
        }
        // The text entries are written after the row, so a failure there needs
        // the row's pre-image. Without text the write reverses itself.
        let mut undo = Vec::new();
        if !self
            .declared_text_fields(database_id, tid, collection)
            .is_empty()
        {
            match self.capture_vector_rows_removal(&index_key, tid, collection, &[surrogate]) {
                Ok(entry) => undo.push(entry),
                Err(e) => return self.response_error(task, e),
            }
        }
        if let Err(e) = self.write_vector_direct_row(VectorDirectRowWrite {
            index_key: &index_key,
            tid,
            collection,
            surrogate,
            vector,
            fields: &fields,
            sidecar: &sidecar,
        }) {
            if undo.is_empty() {
                return self.response_error(task, e);
            }
            return self.undo_vector_direct_write(task, tid, undo, e);
        }
        if let Err(e) =
            self.settle_vector_direct_write(task, &index_key, tid, collection, &[surrogate])
        {
            return self.response_error(task, e);
        }

        // Answered only once every step above has succeeded, so a statement
        // that fails after the row landed reports the failure rather than a row
        // set. The bytes projected are the ones just handed to the sparse store,
        // which is what a later `SELECT` re-reads verbatim.
        if let Some(spec) = returning {
            let storage_key = nodedb_types::StorageKey::for_surrogate(surrogate);
            return self.vector_stored_returning_response(
                task,
                spec,
                rls_filters,
                VectorRowColumns {
                    identity: &identity_column,
                    vector: field,
                },
                &[(&storage_key, sidecar.as_slice(), vector)],
            );
        }
        if !on_conflict_updates.is_empty() {
            let op = if existing { "update" } else { "insert" };
            return self.response_affected_with_op(task, 1, op);
        }
        self.response_affected(task, 1)
    }
}

#[cfg(test)]
#[path = "vector_upsert_tests.rs"]
mod tests;
