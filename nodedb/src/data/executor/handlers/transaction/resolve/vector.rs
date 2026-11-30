// SPDX-License-Identifier: BUSL-1.1

//! Vector serializer for transaction resolve.
//!
//! The HNSW-indexed vector ops are **plan-driven**. A vector post-image has
//! no compact absolute form, so the redo record logs the INSERT itself and
//! replay rebuilds the index (`replay_vector_wal`, dispatched from the redo
//! reconstitute path). This module reads the [`VectorOp`] plan node directly
//! and emits the SAME engine-native WAL sub-record shape the autocommit
//! vector path produces, reusing its encoders
//! (`control::server::wal_dispatch::vector`) so producer and replay never
//! drift:
//!
//! * `Insert` → `RecordType::VectorPut`, the 6-element
//!   `(collection, vector, dim, field_name, surrogate, provenance)`
//!   shape carrying the row's cross-engine surrogate identity.
//! * `BatchInsert` → `RecordType::VectorPut`, the 4-element
//!   `(collection, vectors, dim, surrogates)` shape carrying each vector's
//!   surrogate identity.
//! * `Delete` → `RecordType::VectorDelete`, `(collection, vector_id, None)`.
//! * `DeleteBySurrogate` → `RecordType::VectorDelete`,
//!   `(collection, surrogate, field_name, provenance)`.
//! * `DirectInsert` / `DirectInsertIfAbsent` / `DirectUpsert` /
//!   `DirectUpdate` / `DirectDelete` / `DirectTruncate` and a
//!   `DirectBatchWrite` page register their collection only: a
//!   vector-primary row is staged whole, so those resolve from the overlay
//!   (`vector_primary`).
//! * `MultiVectorInsert` → `RecordType::MultiVectorPut`, the 6-element
//!   flattened multi-vector shape (`replay_multi_vector_put`).
//! * `MultiVectorDelete` → `RecordType::MultiVectorDelete`,
//!   `(collection, field_name, document_surrogate)` (`replay_multi_vector_delete`).
//! * `SparseInsert` → `RecordType::SparseVectorPut`,
//!   `(collection, field_name, doc_id, entries)` (`replay_sparse_put`).
//! * `SparseDelete` → `RecordType::SparseVectorDelete`,
//!   `(collection, field_name, doc_id)` (`replay_sparse_delete`).
//!
//! The multi-vector and sparse ops share the autocommit WAL shapes emitted by `wal_append_vector_op`
//! and decoded by `replay_vector_extended_wal`, which the redo replay path
//! invokes after `replay_vector_wal`, so producer and replay never drift.
//!
//! ## Ops that raise a typed error
//!
//! `SetParams` (vector-index DDL) raises a typed error, matching how the KV /
//! document serializers reject index / DDL ops: a `CREATE VECTOR INDEX` rides
//! its own autocommit `VectorParams` record, not a transaction redo.
//!
//! ## Ops that emit nothing
//!
//! Read and index-maintenance ops carry no persisted logical post-image: the
//! logical vectors survive via their `VectorPut` records and the index is
//! rebuilt from them on replay, so `Seal` / `CompactIndex` / `Rebuild` are
//! naturally reconstructed and need no redo sub-record.
//!
//! ## Determinism
//!
//! Emission is in plan order, which is already deterministic (the plan set is a
//! fixed `&[PhysicalPlan]`). A `VectorParams` record would have to precede its
//! puts on replay, but `SetParams` is rejected here, so ordering reduces to the
//! given plan order.

use nodedb_physical::physical_plan::{VectorOp, VectorResolvedMutation};
use nodedb_wal::record::RecordType;

use super::sink::OpSink;
use super::vector_primary::{VectorPrimaryCollections, VectorPrimarySpec, note_direct_write};
use super::vector_primary_chunk::{VectorResolvedChunkWriter, VectorResolvedTarget};
use crate::control::server::wal_dispatch::{
    VectorResolvedDirectWritePayload, encode_multi_vector_delete_payload,
    encode_multi_vector_put_payload, encode_sparse_vector_delete_payload,
    encode_sparse_vector_put_payload, encode_vector_batch_put_payload,
    encode_vector_delete_by_surrogate_payload, encode_vector_delete_payload,
    encode_vector_put_payload, encode_vector_resolved_direct_write_payload,
};
use crate::wal::RedoSubRecord;

/// Append the redo sub-record(s) for a single vector plan op to `ops`.
///
/// Writes serialize to their engine-native record shape (`VectorPut` /
/// `VectorDelete` / `MultiVectorPut` / `MultiVectorDelete` / `SparseVectorPut`
/// / `SparseVectorDelete`); a vector-primary direct write registers its
/// collection in `direct_writes`; read and index-maintenance ops emit nothing;
/// vector-index DDL (`SetParams`) raises a typed error (see module docs).
pub(super) fn serialize_vector_op(
    op: &VectorOp,
    ops: &mut dyn OpSink,
    direct_writes: &mut VectorPrimaryCollections,
    budget: Option<usize>,
) -> crate::Result<()> {
    match op {
        VectorOp::Insert {
            collection,
            vector,
            dim,
            field_name,
            surrogate,
            pk_bytes: _,
            provenance,
        } => {
            let payload = encode_vector_put_payload(
                collection.as_str(),
                vector,
                *dim,
                field_name,
                *surrogate,
                provenance.as_ref(),
            )?;
            ops.push(RedoSubRecord {
                record_type: RecordType::VectorPut as u32,
                payload,
            });
            Ok(())
        }
        VectorOp::BatchInsert {
            collection,
            vectors,
            dim,
            surrogates,
        } => {
            let payload =
                encode_vector_batch_put_payload(collection.as_str(), vectors, *dim, surrogates)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::VectorPut as u32,
                payload,
            });
            Ok(())
        }
        VectorOp::Delete {
            collection,
            vector_id,
        } => {
            let payload = encode_vector_delete_payload(collection.as_str(), *vector_id)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::VectorDelete as u32,
                payload,
            });
            Ok(())
        }
        VectorOp::DeleteBySurrogate {
            collection,
            surrogate,
            field_name,
            provenance,
        } => {
            let payload = encode_vector_delete_by_surrogate_payload(
                collection.as_str(),
                *surrogate,
                field_name,
                provenance.as_ref(),
            )?;
            ops.push(RedoSubRecord {
                record_type: RecordType::VectorDelete as u32,
                payload,
            });
            Ok(())
        }

        // Read families: no persisted post-image.
        VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::QueryStats { .. } => Ok(()),

        // Index maintenance: the logical vectors survive via their `VectorPut`
        // records and the index is rebuilt from them on replay, so seal /
        // compact / rebuild are reconstructed without a redo sub-record.
        VectorOp::Seal { .. } | VectorOp::CompactIndex { .. } | VectorOp::Rebuild { .. } => Ok(()),

        // Vector-index DDL: refused (see `refuse_vector_op`).
        VectorOp::SetParams { .. } | VectorOp::DropIndex { .. } => refuse_vector_op(op),

        // Vector-primary direct writes: the overlay holds each staged row, so
        // the op only registers its collection (`vector_primary`).
        VectorOp::DirectUpsert {
            collection,
            field,
            surrogate,
            pk_bytes,
            quantization,
            storage_dtype,
            payload_indexes,
            ..
        }
        | VectorOp::DirectInsert {
            collection,
            field,
            surrogate,
            pk_bytes,
            quantization,
            storage_dtype,
            payload_indexes,
            ..
        }
        | VectorOp::DirectInsertIfAbsent {
            collection,
            field,
            surrogate,
            pk_bytes,
            quantization,
            storage_dtype,
            payload_indexes,
            ..
        } => {
            note_direct_write(
                direct_writes,
                collection.as_str(),
                field,
                Some(spec(*quantization, *storage_dtype, payload_indexes)),
                Some((*surrogate, pk_bytes.as_slice())),
            );
            Ok(())
        }
        // A page stages each row as its point write: a session block
        // splits it on the Control Plane, and a Calvin stage expands it. The
        // overlay holds every row, so the page registers its collection and
        // each row's key, as each point write does.
        VectorOp::DirectBatchWrite {
            collection,
            field,
            rows,
            quantization,
            storage_dtype,
            payload_indexes,
            ..
        } => {
            note_direct_write(
                direct_writes,
                collection.as_str(),
                field,
                Some(spec(*quantization, *storage_dtype, payload_indexes)),
                None,
            );
            for row in rows {
                note_direct_write(
                    direct_writes,
                    collection.as_str(),
                    field,
                    None,
                    Some((row.surrogate, row.pk_bytes.as_slice())),
                );
            }
            Ok(())
        }
        VectorOp::DirectUpdate {
            collection,
            field,
            quantization,
            storage_dtype,
            payload_indexes,
            ..
        } => {
            note_direct_write(
                direct_writes,
                collection.as_str(),
                field,
                Some(spec(*quantization, *storage_dtype, payload_indexes)),
                None,
            );
            Ok(())
        }
        VectorOp::DirectDelete {
            collection, field, ..
        }
        | VectorOp::DirectTruncate {
            collection, field, ..
        } => {
            note_direct_write(direct_writes, collection.as_str(), field, None, None);
            Ok(())
        }
        // Resolved vector-primary write, replayed via
        // `replay_vector_resolved_direct_write`: the same record the
        // autocommit path appends, carrying every row's stored image.
        VectorOp::ResolvedDirectWrite {
            collection,
            field,
            quantization,
            storage_dtype,
            payload_indexes,
            mutations,
            response_payload: _,
            rls_write_check: _,
        } => {
            if budget.is_none() || mutations.is_empty() {
                let payload = encode_vector_resolved_direct_write_payload(
                    VectorResolvedDirectWritePayload {
                        collection: collection.as_str(),
                        field,
                        quantization: *quantization,
                        storage_dtype: *storage_dtype,
                        payload_indexes,
                        mutations,
                    },
                )?;
                ops.push(RedoSubRecord {
                    record_type: RecordType::VectorResolvedDirectWrite as u32,
                    payload,
                });
                return Ok(());
            }
            let mut writer = VectorResolvedChunkWriter::new(
                VectorResolvedTarget {
                    collection: collection.as_str(),
                    field,
                    quantization: *quantization,
                    storage_dtype: *storage_dtype,
                    payload_indexes,
                },
                budget,
            )?;
            for mutation in mutations {
                if matches!(mutation, VectorResolvedMutation::Delete { .. }) {
                    writer.push(mutation.clone(), ops)?;
                }
            }
            for mutation in mutations {
                if !matches!(mutation, VectorResolvedMutation::Delete { .. }) {
                    writer.push(mutation.clone(), ops)?;
                }
            }
            writer.flush(ops)
        }
        // The resolve pass writes nothing; the mutations it decides are
        // proposed separately by the write-resolve orchestrator.
        VectorOp::ResolveDirectWrite(_) => Ok(()),
        // Multi-vector (ColBERT-style) insert, replayed via
        // `replay_multi_vector_put`.
        // The record carries the bound surrogate. Replay needs no key.
        VectorOp::MultiVectorInsert {
            collection,
            field_name,
            document_surrogate,
            pk_bytes: _,
            vectors,
            count,
            dim,
        } => {
            let payload = encode_multi_vector_put_payload(
                collection.as_str(),
                field_name,
                *document_surrogate,
                vectors,
                *count,
                *dim,
            )?;
            ops.push(RedoSubRecord {
                record_type: RecordType::MultiVectorPut as u32,
                payload,
            });
            Ok(())
        }
        // Multi-vector delete, replayed via `replay_multi_vector_delete`.
        VectorOp::MultiVectorDelete {
            collection,
            field_name,
            document_surrogate,
        } => {
            let payload = encode_multi_vector_delete_payload(
                collection.as_str(),
                field_name,
                *document_surrogate,
            )?;
            ops.push(RedoSubRecord {
                record_type: RecordType::MultiVectorDelete as u32,
                payload,
            });
            Ok(())
        }
        // Sparse-vector insert, replayed via `replay_sparse_put`.
        VectorOp::SparseInsert {
            collection,
            field_name,
            doc_id,
            entries,
        } => {
            let payload =
                encode_sparse_vector_put_payload(collection.as_str(), field_name, doc_id, entries)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::SparseVectorPut as u32,
                payload,
            });
            Ok(())
        }
        // Sparse-vector delete, replayed via `replay_sparse_delete`.
        VectorOp::SparseDelete {
            collection,
            field_name,
            doc_id,
        } => {
            let payload =
                encode_sparse_vector_delete_payload(collection.as_str(), field_name, doc_id)?;
            ops.push(RedoSubRecord {
                record_type: RecordType::SparseVectorDelete as u32,
                payload,
            });
            Ok(())
        }
    }
}

/// Refuse a vector op that no transaction resolves: vector-index DDL. It is
/// rejected like the KV and document index DDL. A CREATE VECTOR INDEX rides
/// its own autocommit `VectorParams` record, and a DROP INDEX its own
/// `VectorIndexDrop` record, never a transaction redo. Every other op passes.
pub(super) fn refuse_vector_op(op: &VectorOp) -> crate::Result<()> {
    match op {
        VectorOp::SetParams { .. } => Err(crate::Error::PlanError {
            detail: "vector SetParams (index DDL) is not supported in transaction resolve"
                .to_string(),
        }),
        VectorOp::DropIndex { .. } => Err(crate::Error::PlanError {
            detail: "vector DropIndex (index DDL) is not supported in transaction resolve"
                .to_string(),
        }),
        VectorOp::Insert { .. }
        | VectorOp::BatchInsert { .. }
        | VectorOp::Delete { .. }
        | VectorOp::DeleteBySurrogate { .. }
        | VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::QueryStats { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. }
        | VectorOp::DirectUpsert { .. }
        | VectorOp::DirectInsert { .. }
        | VectorOp::DirectInsertIfAbsent { .. }
        | VectorOp::DirectBatchWrite { .. }
        | VectorOp::DirectUpdate { .. }
        | VectorOp::DirectDelete { .. }
        | VectorOp::DirectTruncate { .. }
        | VectorOp::ResolvedDirectWrite { .. }
        | VectorOp::ResolveDirectWrite(_)
        | VectorOp::MultiVectorInsert { .. }
        | VectorOp::MultiVectorDelete { .. }
        | VectorOp::SparseInsert { .. }
        | VectorOp::SparseDelete { .. } => Ok(()),
    }
}

/// The index settings a direct insert-family or update plan carries.
fn spec(
    quantization: nodedb_types::VectorQuantization,
    storage_dtype: nodedb_types::VectorStorageDtype,
    payload_indexes: &[(String, nodedb_types::PayloadIndexKind)],
) -> VectorPrimarySpec {
    VectorPrimarySpec {
        quantization,
        storage_dtype,
        payload_indexes: payload_indexes.to_vec(),
    }
}
