// SPDX-License-Identifier: BUSL-1.1

//! WAL replay for the vector-engine write ops that live outside the plain
//! HNSW put/delete path: vector-primary direct upsert, sparse-vector
//! insert/delete, and multi-vector (ColBERT-style) insert/delete.
//!
//! Runs during startup after `replay_vector_wal` (so `VectorParams` are
//! already registered) and after the vector and sparse checkpoints are loaded
//! (so their replay stamps gate re-application).
//!
//! ## Stamp discipline
//!
//! Direct-upsert and multi-vector writes append HNSW nodes, which are not
//! idempotent under double replay (`insert_with_surrogate` /
//! `insert_multi_vector` never dedup). A record the restored vector
//! checkpoint's stamp names is skipped (`vector_replay_skips`). Every other
//! record replays, including a lower-LSN record that was still in flight when
//! the checkpoint was written.
//!
//! Sparse insert and delete are gated the same way by the sparse-vector
//! checkpoint's stamp (`sparse_vector_replay_skips`).

use nodedb_physical::physical_plan::VectorOp;
use nodedb_wal::record::RecordType;

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::control::server::wal_dispatch::VectorDirectUpsertRecord;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::wal_replay_vector_redo::RedoVectorWrite;
use crate::types::DatabaseId;

impl CoreLoop {
    /// Replay the extended vector-engine write records (direct upsert, sparse
    /// insert/delete, multi-vector insert/delete) to rebuild in-memory state
    /// after a crash.
    pub fn replay_vector_extended_wal(
        &mut self,
        records: &[nodedb_wal::WalRecord],
        num_cores: usize,
        tombstones: &nodedb_wal::TombstoneSet,
    ) {
        let mut applied = 0usize;
        let mut skipped = 0usize;

        // Each record applies at the system ordinal its live apply stamped.
        let outer_ordinal = self.apply_scope.replicated_ordinal;
        for record in records {
            if self.replay_halted() {
                break;
            }
            self.apply_scope.replicated_ordinal = record.system_ordinal().or(outer_ordinal);
            let record_type = RecordType::from_raw(record.logical_record_type());
            let is_target = matches!(
                record_type,
                Some(RecordType::VectorDirectUpsert)
                    | Some(RecordType::VectorDirectDelete)
                    | Some(RecordType::VectorDirectUpdate)
                    | Some(RecordType::VectorDirectTruncate)
                    | Some(RecordType::VectorResolvedDirectWrite)
                    | Some(RecordType::SparseVectorPut)
                    | Some(RecordType::SparseVectorDelete)
                    | Some(RecordType::MultiVectorPut)
                    | Some(RecordType::MultiVectorDelete)
            );
            if !is_target {
                continue;
            }

            // Per-core routing: each core only replays records for its vShards.
            let vshard_id = record.header.vshard_id as usize;
            let target_core = if num_cores > 0 {
                vshard_id % num_cores
            } else {
                0
            };
            if target_core != self.core_id {
                skipped += 1;
                continue;
            }

            let tenant_id = record.header.tenant_id;
            let database_id = record.header.database_id;
            let record_lsn = record.header.lsn;

            let did_apply = match record_type {
                Some(RecordType::VectorDirectUpsert) => self.replay_direct_upsert(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::VectorDirectDelete) => self.replay_direct_delete(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::VectorDirectUpdate) => self.replay_direct_update(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::VectorDirectTruncate) => self.replay_direct_truncate(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::VectorResolvedDirectWrite) => self
                    .replay_vector_resolved_direct_write(
                        &record.payload,
                        tenant_id,
                        database_id,
                        record_lsn,
                        tombstones,
                    ),
                Some(RecordType::MultiVectorPut) => self.replay_multi_vector_put(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::MultiVectorDelete) => self.replay_multi_vector_delete(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::SparseVectorPut) => self.replay_sparse_put(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                Some(RecordType::SparseVectorDelete) => self.replay_sparse_delete(
                    &record.payload,
                    tenant_id,
                    database_id,
                    record_lsn,
                    tombstones,
                ),
                _ => false,
            };
            if did_apply {
                applied += 1;
            } else {
                skipped += 1;
            }
        }
        self.apply_scope.replicated_ordinal = outer_ordinal;

        if applied > 0 {
            tracing::info!(
                core = self.core_id,
                applied,
                skipped,
                "WAL extended-vector replay complete"
            );
        }
    }

    /// Replay one `VectorDirectUpsert` record. Decodes the shape produced by
    /// `encode_vector_direct_upsert_payload` and routes to the live handler so
    /// the HNSW node, payload bitmap indexes, sparse-store body, and collection
    /// config are all restored identically to the live path.
    fn replay_direct_upsert(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let tombstones = tombstones.for_database(database_id);
        let Ok((
            collection,
            field,
            surrogate_u32,
            pk_bytes,
            vector,
            payload_bytes,
            quantization,
            storage_dtype,
            payload_indexes,
            intent,
            on_conflict_updates,
        )) = zerompk::from_msgpack::<VectorDirectUpsertRecord>(payload)
        else {
            self.replay_record_unapplied(
                "vector",
                "direct_upsert_decode",
                record_lsn,
                "VectorDirectUpsert payload does not decode",
            );
            return false;
        };
        if tombstones.is_tombstoned(tenant_id, &collection, record_lsn) {
            return false;
        }
        let index_key = CoreLoop::vector_index_key(database_id, tenant_id, &collection, &field);
        // The restored checkpoint holds this write; re-applying it appends a
        // duplicate HNSW node.
        if self.vector_replay_skips(record_lsn) {
            return false;
        }
        let surrogate = nodedb_types::Surrogate::new(surrogate_u32);
        if !self.redo_vector_prelude(
            RedoVectorWrite {
                index_key: &index_key,
                tid: tenant_id,
                collection: &collection,
                dim: vector.len(),
                surrogates: &[surrogate],
                ids: &[],
                sidecars: true,
            },
            None,
            record_lsn,
        ) {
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
        let task = Self::replay_vector_task(
            nodedb_types::TenantId::new(tenant_id),
            DatabaseId::new(database_id),
            vshard,
            PhysicalPlan::Vector(VectorOp::DirectUpsert {
                collection: qualified,
                field: field.clone(),
                surrogate,
                pk_bytes,
                vector: vector.clone(),
                payload: payload_bytes.clone(),
                quantization,
                storage_dtype,
                payload_indexes: payload_indexes.clone(),
                // Replay re-applies a durable record; the statement that asked
                // for rows is long gone, and its write policy was decided when
                // the record was written.
                returning: None,
                rls_filters: Vec::new(),
                on_conflict_updates: on_conflict_updates.clone(),
                rls_write_check: nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
            }),
            Self::replay_record_lsn(record_lsn),
        );
        let response = self.execute_vector_direct_upsert(
            crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams {
                task: &task,
                tid: tenant_id,
                collection: &collection,
                field: &field,
                surrogate,
                vector: &vector,
                payload: &payload_bytes,
                quantization,
                storage_dtype,
                payload_indexes: &payload_indexes,
                intent,
                on_conflict_updates: &on_conflict_updates,
                rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
            },
        );
        if response.status != Status::Ok {
            self.replay_record_rejected(
                "vector",
                record_lsn,
                response.error_code,
                &format!("vector direct upsert into '{collection}' failed"),
            );
            return false;
        }
        true
    }

    /// Replay one `MultiVectorPut` record.
    fn replay_multi_vector_put(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let tombstones = tombstones.for_database(database_id);
        let Ok((collection, field_name, doc_surrogate_u32, vectors_flat, count, dim)) =
            zerompk::from_msgpack::<(String, String, u32, Vec<f32>, usize, usize)>(payload)
        else {
            self.replay_record_unapplied(
                "vector",
                "multi_vector_put_decode",
                record_lsn,
                "MultiVectorPut payload does not decode",
            );
            return false;
        };
        if tombstones.is_tombstoned(tenant_id, &collection, record_lsn) {
            return false;
        }
        let index_key =
            CoreLoop::vector_index_key(database_id, tenant_id, &collection, &field_name);
        if self.vector_replay_skips(record_lsn) {
            return false;
        }
        let document_surrogate = nodedb_types::Surrogate::new(doc_surrogate_u32);
        if !self.redo_vector_prelude(
            RedoVectorWrite {
                index_key: &index_key,
                tid: tenant_id,
                collection: &collection,
                dim,
                surrogates: &[document_surrogate],
                ids: &[],
                sidecars: false,
            },
            None,
            record_lsn,
        ) {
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
        let task = Self::replay_vector_task(
            nodedb_types::TenantId::new(tenant_id),
            DatabaseId::new(database_id),
            vshard,
            PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
                collection: qualified,
                field_name: field_name.clone(),
                document_surrogate,
                pk_bytes: None,
                vectors: vectors_flat.clone(),
                count,
                dim,
            }),
            Self::replay_record_lsn(record_lsn),
        );
        let response = self.execute_multi_vector_insert(
            crate::data::executor::handlers::vector_multi::MultiVectorInsertParams {
                task: &task,
                tid: tenant_id,
                collection: &collection,
                field_name: &field_name,
                document_surrogate,
                vectors_flat: &vectors_flat,
                count,
                dim,
            },
        );
        if response.status != Status::Ok {
            self.replay_record_rejected(
                "vector",
                record_lsn,
                response.error_code,
                &format!("multi-vector insert into '{collection}' failed"),
            );
            return false;
        }
        true
    }

    /// Replay one `MultiVectorDelete` record. Delete is idempotent (an absent
    /// document is a no-op), so it is not treated as an error when nothing is
    /// removed; the watermark is still advanced to gate lower records.
    fn replay_multi_vector_delete(
        &mut self,
        payload: &[u8],
        tenant_id: u64,
        database_id: u64,
        record_lsn: u64,
        tombstones: &nodedb_wal::TombstoneSet,
    ) -> bool {
        let tombstones = tombstones.for_database(database_id);
        let Ok((collection, field_name, doc_surrogate_u32)) =
            zerompk::from_msgpack::<(String, String, u32)>(payload)
        else {
            self.replay_record_unapplied(
                "vector",
                "multi_vector_delete_decode",
                record_lsn,
                "MultiVectorDelete payload does not decode",
            );
            return false;
        };
        if tombstones.is_tombstoned(tenant_id, &collection, record_lsn) {
            return false;
        }
        let index_key =
            CoreLoop::vector_index_key(database_id, tenant_id, &collection, &field_name);
        if self.vector_replay_skips(record_lsn) {
            return false;
        }
        let document_surrogate = nodedb_types::Surrogate::new(doc_surrogate_u32);
        if !self.redo_vector_prelude(
            RedoVectorWrite {
                index_key: &index_key,
                tid: tenant_id,
                collection: &collection,
                dim: 0,
                surrogates: &[document_surrogate],
                ids: &[],
                sidecars: false,
            },
            None,
            record_lsn,
        ) {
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
        let task = Self::replay_vector_task(
            nodedb_types::TenantId::new(tenant_id),
            DatabaseId::new(database_id),
            vshard,
            PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
                collection: qualified,
                field_name: field_name.clone(),
                document_surrogate,
            }),
            Self::replay_record_lsn(record_lsn),
        );
        // The delete is idempotent: an already-absent document answers Ok.
        // Advance the watermark regardless so a later checkpoint records the
        // removal and gates the record on the next run.
        let response = self.execute_multi_vector_delete(
            &task,
            tenant_id,
            &collection,
            &field_name,
            document_surrogate,
        );
        if response.status == crate::bridge::envelope::Status::Error {
            self.replay_record_rejected(
                "vector",
                record_lsn,
                response.error_code,
                "multi-vector delete",
            );
            return false;
        }
        true
    }
}

#[cfg(test)]
#[path = "wal_replay_vector_extended_tests.rs"]
mod tests;
