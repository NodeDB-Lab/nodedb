// SPDX-License-Identifier: BUSL-1.1

//! Data Plane handler for `VectorOp::ResolvedDirectWrite`. Runs on every
//! replica; the plan carries the decided verdict and mutations, nothing
//! recomputed.
//!
//! Drift check: every mutation's pre-image is checked against the stored
//! sidecar before the first mutation runs, all-or-nothing; a failure returns
//! `OllpRetryRequired` — same contract the KV resolved-write apply uses.
//! WAL replay applies the same mutations through
//! [`CoreLoop::apply_vector_resolved_mutations`] with no drift check: a
//! replayed record is the committed history, not a proposal.

use std::collections::HashMap;

use nodedb_physical::physical_plan::VectorResolvedMutation;
use nodedb_types::{RlsWriteCheck, Surrogate, Value};
use tracing::debug;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::newest_ordinals::collection_vshard;
use crate::data::executor::handlers::rls_write_gate;
use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::vector_write::VectorWriteTarget;
use crate::data::executor::handlers::vector_direct_row::{
    VectorDirectIndexSpec, VectorDirectRowWrite, VectorIndexKey,
};
use crate::data::executor::handlers::vector_direct_update::VectorPlannedRow;
use crate::data::executor::handlers::vector_upsert::decode_payload_lowercased;
use crate::data::executor::task::ExecutionTask;

/// The index a resolved write lands in, with the settings a first write
/// registers on a new index. The vector width comes from each mutation.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct VectorResolvedIndexSpec<'a> {
    pub collection: &'a str,
    pub field: &'a str,
    pub quantization: nodedb_types::VectorQuantization,
    pub storage_dtype: nodedb_types::VectorStorageDtype,
    pub payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
}

impl VectorResolvedIndexSpec<'_> {
    fn with_dim(&self, dim: usize) -> VectorDirectIndexSpec<'_> {
        VectorDirectIndexSpec {
            collection: self.collection,
            field: self.field,
            dim,
            quantization: self.quantization,
            storage_dtype: self.storage_dtype,
            payload_indexes: self.payload_indexes,
        }
    }
}

/// Parameters for [`CoreLoop::execute_vector_resolved_direct_write`].
pub(in crate::data::executor) struct VectorResolvedApplyParams<'a> {
    pub task: &'a ExecutionTask,
    pub tid: u64,
    pub index: VectorResolvedIndexSpec<'a>,
    pub mutations: &'a [VectorResolvedMutation],
    pub response_payload: &'a [u8],
    /// Carries the verdict the Control Plane decided; the gate stays on
    /// every write path even as a no-op here.
    pub rls_write_check: &'a RlsWriteCheck,
}

impl CoreLoop {
    /// Handle `VectorOp::ResolvedDirectWrite`: check every pre-image, apply
    /// every mutation, and return the shipped payload verbatim.
    pub(in crate::data::executor) fn execute_vector_resolved_direct_write(
        &mut self,
        params: VectorResolvedApplyParams<'_>,
    ) -> Response {
        let VectorResolvedApplyParams {
            task,
            tid,
            index,
            mutations,
            response_payload,
            rls_write_check,
        } = params;
        debug!(
            core = self.core_id,
            collection = %index.collection,
            count = mutations.len(),
            "vector resolved direct write"
        );
        let database_id = task.request.database_id.as_u64();
        if let Err(e) = self.check_vector_resolved_preconditions(
            database_id,
            tid,
            index,
            mutations,
            rls_write_check,
        ) {
            return self.response_error(task, e);
        }
        // A name with no vShard here is refused before the first row changes.
        if let Err(e) = collection_vshard(task.request.database_id, index.collection) {
            return self.response_error(task, e);
        }
        // A mutation that fails is put back with the ones before it.
        let mut touched = Vec::with_capacity(mutations.len());
        let mut undo_log = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            match self.apply_vector_resolved_mutation(
                task,
                tid,
                index,
                mutation,
                rls_write_check,
                &mut undo_log,
            ) {
                Ok(mut rows) => touched.append(&mut rows),
                Err(e) => return self.undo_vector_direct_write(task, tid, undo_log, e),
            }
        }
        if !touched.is_empty() {
            let index_key =
                CoreLoop::vector_index_key(database_id, tid, index.collection, index.field);
            if let Err(e) =
                self.settle_vector_direct_write(task, &index_key, tid, index.collection, &touched)
            {
                return self.response_error(task, e);
            }
        }
        self.response_with_payload(task, response_payload.to_vec())
    }

    /// Apply one mutation of a write and return the surrogates it touched.
    /// `undo_log` holds an entry for each mutation applied before it, and gets
    /// this one's entry before anything changes.
    fn apply_vector_resolved_mutation(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        index: VectorResolvedIndexSpec<'_>,
        mutation: &VectorResolvedMutation,
        rls_write_check: &RlsWriteCheck,
        undo_log: &mut Vec<UndoEntry>,
    ) -> Result<Vec<Surrogate>, ErrorCode> {
        if !undo_log.is_empty() {
            crate::fail_point_err!(
                self.fail_scope,
                "vector_direct::resolved_later_row",
                |detail: String| ErrorCode::Internal { detail }
            );
        }
        let database_id = task.request.database_id.as_u64();
        let index_key = CoreLoop::vector_index_key(database_id, tid, index.collection, index.field);
        let undo = self
            .capture_vector_write_undo(VectorWriteTarget {
                index_key: &index_key,
                tid,
                collection: index.collection,
                surrogates: &[mutation.surrogate()],
                ids: &[],
                sidecars: true,
            })
            .map_err(ErrorCode::from)?;
        undo_log.push(undo);
        self.apply_vector_resolved_mutations(
            task,
            tid,
            index,
            std::slice::from_ref(mutation),
            rls_write_check,
        )
    }

    /// Refuse the whole write when any row moved past what the resolve read.
    /// A vector that no longer fits the index is the same constraint error
    /// the live write reports. Every refusal the apply pass can answer is
    /// decided here, before the first mutation lands.
    fn check_vector_resolved_preconditions(
        &self,
        database_id: u64,
        tid: u64,
        index: VectorResolvedIndexSpec<'_>,
        mutations: &[VectorResolvedMutation],
        rls_write_check: &RlsWriteCheck,
    ) -> Result<(), ErrorCode> {
        let index_key = CoreLoop::vector_index_key(database_id, tid, index.collection, index.field);
        // An absent index takes the width of the first vector written into
        // it, so every vector in the write must share one width.
        let mut width: Option<usize> = None;
        for mutation in mutations {
            if let Some(vector) = mutation.stored_vector() {
                self.check_vector_direct_index(database_id, tid, &index.with_dim(vector.len()))?;
                if let Some(&declared) = self.declared_dims.get(&index_key)
                    && declared != 0
                    && declared != vector.len()
                {
                    return Err(super::super::vector::dimension_mismatch(
                        declared,
                        vector.len(),
                    ));
                }
                match width {
                    Some(first) if first != vector.len() => {
                        return Err(super::super::vector::dimension_mismatch(
                            first,
                            vector.len(),
                        ));
                    }
                    Some(_) => {}
                    None => width = Some(vector.len()),
                }
            }
            match mutation {
                VectorResolvedMutation::Update { merged_payload, .. } => {
                    decode_resolved_payload(
                        merged_payload,
                        rls_write_check,
                        tid,
                        index.collection,
                        &self.crs_context(),
                    )?;
                }
                VectorResolvedMutation::Upsert { payload, .. } => {
                    decode_resolved_payload(
                        payload,
                        rls_write_check,
                        tid,
                        index.collection,
                        &self.crs_context(),
                    )?;
                }
                VectorResolvedMutation::Delete { .. } => {}
            }
            let surrogate = mutation.surrogate();
            let bound = self.vector_direct_node(&index_key, surrogate).is_some();
            let stored = if bound {
                self.vector_sidecar_bytes(database_id, tid, index.collection, surrogate)?
                    .unwrap_or_default()
            } else {
                Vec::new()
            };
            let unchanged = match mutation {
                VectorResolvedMutation::Delete { old_payload, .. }
                | VectorResolvedMutation::Update { old_payload, .. } => {
                    bound && stored == *old_payload
                }
                VectorResolvedMutation::Upsert {
                    old_payload: None, ..
                } => !bound,
                VectorResolvedMutation::Upsert {
                    old_payload: Some(old),
                    ..
                } => bound && stored == *old,
            };
            if !unchanged {
                return Err(ErrorCode::OllpRetryRequired);
            }
        }
        Ok(())
    }

    /// Apply every mutation in order and return the surrogates touched. A
    /// `Delete` / `Update` whose node is gone applies nothing, so a replay
    /// over a restored checkpoint is idempotent; an `Upsert` always lands.
    pub(in crate::data::executor) fn apply_vector_resolved_mutations(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        index: VectorResolvedIndexSpec<'_>,
        mutations: &[VectorResolvedMutation],
        rls_write_check: &RlsWriteCheck,
    ) -> Result<Vec<Surrogate>, ErrorCode> {
        let database_id = task.request.database_id.as_u64();
        let collection = index.collection;
        let probe_key = CoreLoop::vector_index_key(database_id, tid, collection, index.field);
        let mut touched: Vec<Surrogate> = Vec::with_capacity(mutations.len());
        for mutation in mutations {
            match mutation {
                VectorResolvedMutation::Delete { surrogate, .. } => {
                    if self
                        .remove_vector_direct_row(&probe_key, tid, collection, *surrogate)?
                        .is_some()
                    {
                        touched.push(*surrogate);
                    }
                }
                VectorResolvedMutation::Update {
                    surrogate,
                    new_vector,
                    merged_payload,
                    old_payload,
                } => {
                    if self.vector_direct_node(&probe_key, *surrogate).is_none() {
                        continue;
                    }
                    let index_key: VectorIndexKey = match new_vector {
                        Some(vector) => {
                            self.vector_direct_index(task, tid, &index.with_dim(vector.len()))?
                        }
                        None => probe_key.clone(),
                    };
                    let fields = decode_resolved_payload(
                        merged_payload,
                        rls_write_check,
                        tid,
                        collection,
                        &self.crs_context(),
                    )?;
                    let row = VectorPlannedRow {
                        surrogate: *surrogate,
                        fields,
                        sidecar: merged_payload.clone(),
                        old_sidecar: old_payload.clone(),
                    };
                    self.apply_vector_direct_update_row(
                        &index_key,
                        tid,
                        collection,
                        &row,
                        new_vector.as_deref(),
                    )?;
                    touched.push(*surrogate);
                }
                VectorResolvedMutation::Upsert {
                    surrogate,
                    pk_bytes: _,
                    vector,
                    payload,
                    old_payload: _,
                } => {
                    let index_key =
                        self.vector_direct_index(task, tid, &index.with_dim(vector.len()))?;
                    let fields = decode_resolved_payload(
                        payload,
                        rls_write_check,
                        tid,
                        collection,
                        &self.crs_context(),
                    )?;
                    self.write_vector_direct_row(VectorDirectRowWrite {
                        index_key: &index_key,
                        tid,
                        collection,
                        surrogate: *surrogate,
                        vector,
                        fields: &fields,
                        sidecar: payload,
                    })?;
                    touched.push(*surrogate);
                }
            }
        }
        Ok(touched)
    }
}

/// Decode a shipped sidecar into the field map the bitmap indexes are built
/// from, running the (already decided) write gate over the same image.
fn decode_resolved_payload(
    payload: &[u8],
    rls_write_check: &RlsWriteCheck,
    tid: u64,
    collection: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<HashMap<String, Value>, ErrorCode> {
    let fields = decode_payload_lowercased(payload).map_err(|e| ErrorCode::Internal {
        detail: format!("vector resolved write on '{collection}': sidecar decode: {e}"),
    })?;
    rls_write_gate::admit_document_value(
        rls_write_check,
        &Value::Object(fields.clone()),
        tid,
        collection,
        crs,
    )?;
    Ok(fields)
}

#[cfg(test)]
#[path = "apply_tests.rs"]
mod tests;
