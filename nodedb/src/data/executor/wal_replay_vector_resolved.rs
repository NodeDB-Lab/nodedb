// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the `VectorResolvedDirectWrite` record.
//!
//! The record carries every row mutation a governed vector-primary write
//! resolved to, each with its full stored image, so replay applies the rows
//! through the same primitives the live apply uses and recomputes nothing.
//! Gated by the per-collection checkpoint watermark like the other direct
//! records: a restored checkpoint already holds every write at or below it.
//! No pre-image is checked — a replayed record is committed history, not a
//! proposal that could have drifted.

use std::collections::HashSet;

use nodedb_physical::physical_plan::{VectorOp, VectorResolvedMutation};

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::VectorResolvedDirectWriteRecord;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_direct_resolve::VectorResolvedIndexSpec;
use crate::data::executor::wal_replay_vector_redo::RedoVectorWrite;
use crate::types::DatabaseId;

/// Return the end offset of the longest prefix starting at `start` whose
/// mutations touch each surrogate at most once.
fn unique_surrogate_slice_end(mutations: &[VectorResolvedMutation], start: usize) -> usize {
    let mut seen = HashSet::with_capacity(mutations.len().saturating_sub(start));
    let mut end = start;
    while end < mutations.len() && seen.insert(mutations[end].surrogate()) {
        end += 1;
    }
    end
}

impl CoreLoop {
    /// Replay one `VectorResolvedDirectWrite` record.
    pub(in crate::data::executor) fn replay_vector_resolved_direct_write(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let tombstones = tombstones.for_database(database_id);
        let Ok((collection, field, quantization, storage_dtype, payload_indexes, mutations)) =
            zerompk::from_msgpack::<VectorResolvedDirectWriteRecord>(payload)
        else {
            self.replay_record_unapplied(
                "vector",
                "resolved_direct_write_decode",
                record_lsn,
                "VectorResolvedDirectWrite payload does not decode",
            );
            return false;
        };
        if tombstones.is_tombstoned(tenant_id, &collection, record_lsn) {
            return false;
        }
        let index_key = CoreLoop::vector_index_key(database_id, tenant_id, &collection, &field);
        if self.vector_replay_skips(record_lsn) {
            return false;
        }
        let dim = mutations
            .iter()
            .find_map(|mutation| mutation.stored_vector())
            .map_or(0, <[f32]>::len);
        if !self.prepare_vector_redo_prelude(&index_key, &collection, dim, record_lsn) {
            return false;
        }
        let Some(vshard) = self.replay_vshard(
            "vector",
            record_lsn,
            DatabaseId::new(database_id),
            &collection,
        ) else {
            return false;
        };
        let Some(qualified) = self.replay_qualified(
            "vector",
            record_lsn,
            DatabaseId::new(database_id),
            collection.clone(),
        ) else {
            return false;
        };
        let rls_write_check = nodedb_types::RlsWriteCheck::already_decided_elsewhere();
        let task = Self::replay_vector_task(
            nodedb_types::TenantId::new(tenant_id),
            DatabaseId::new(database_id),
            vshard,
            PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
                collection: qualified,
                field: field.clone(),
                quantization,
                storage_dtype,
                payload_indexes: payload_indexes.clone(),
                mutations: mutations.clone(),
                response_payload: Vec::new(),
                rls_write_check: rls_write_check.clone(),
            }),
            Self::replay_record_lsn(record_lsn),
        );
        let index = VectorResolvedIndexSpec {
            collection: &collection,
            field: &field,
            quantization,
            storage_dtype,
            payload_indexes: &payload_indexes,
        };
        let recording = self.recording_redo_undo();
        let mut touched = Vec::with_capacity(mutations.len());
        let mut slice_surrogates = Vec::new();
        let mut start = 0;
        while start < mutations.len() {
            let end = if recording {
                // Partition into unique-surrogate slices so each VectorWriteUndo
                // entry observes at most one sidecar version above its floor.
                unique_surrogate_slice_end(&mutations, start)
            } else {
                mutations.len()
            };
            let slice = &mutations[start..end];
            if recording {
                slice_surrogates.clear();
                slice_surrogates.extend(slice.iter().map(VectorResolvedMutation::surrogate));
                if !self.capture_vector_redo_undo(
                    RedoVectorWrite {
                        index_key: &index_key,
                        tid: tenant_id,
                        collection: &collection,
                        dim,
                        surrogates: &slice_surrogates,
                        ids: &[],
                        sidecars: true,
                    },
                    None,
                ) {
                    return false;
                }
            }
            match self.apply_vector_resolved_mutations(
                &task,
                tenant_id,
                index,
                slice,
                &rls_write_check,
            ) {
                Ok(mut part) => touched.append(&mut part),
                Err(e) => {
                    self.replay_record_rejected(
                        "vector",
                        record_lsn,
                        Some(Box::new(e)),
                        &format!("vector resolved direct write on '{collection}' failed"),
                    );
                    return false;
                }
            }
            start = end;
        }
        if !touched.is_empty()
            && let Err(e) =
                self.finish_vector_direct_write(&task, &index_key, tenant_id, &collection, &touched)
        {
            self.replay_record_rejected(
                "vector",
                record_lsn,
                Some(Box::new(e)),
                &format!("vector resolved direct write on '{collection}' could not be noted"),
            );
            return false;
        }
        true
    }
}

#[cfg(test)]
#[path = "wal_replay_vector_resolved_tests.rs"]
mod tests;
