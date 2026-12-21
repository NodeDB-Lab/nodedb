// SPDX-License-Identifier: BUSL-1.1

//! Encode `PhysicalPlan::Vector` variants into `ReplicatedWrite`.

use super::super::types::ReplicatedWrite;
use nodedb_physical::physical_plan::{
    ReturningSpec, UpdateValue, VectorDirectWriteIntent, VectorOp,
};
use nodedb_types::Surrogate;

use crate::control::server::wal_dispatch::{check_logged_patch, logged_rows};

/// Encode a `VectorOp` write variant into its `ReplicatedWrite` wire shape.
///
/// Returns `None` for the read / DDL-Alter variants (`Search`,
/// `MultiSearch`, `QueryStats`, `Seal`, `CompactIndex`, `Rebuild`,
/// `SparseSearch`, `MultiVectorScoreSearch`) — none of those are replicated.
/// Exhaustive over `VectorOp` (not a catch-all): a new variant forces an
/// explicit decision here instead of silently falling through.
///
/// A direct write names its rows and values. A row predicate or a patch
/// expression is refused: `write_resolve` resolves it first.
pub(super) fn encode(op: &VectorOp) -> crate::Result<Option<ReplicatedWrite>> {
    Ok(Some(match op {
        VectorOp::Insert {
            collection,
            vector,
            dim,
            field_name,
            surrogate,
            pk_bytes,
            provenance,
        } => insert(
            collection.as_str(),
            vector,
            *dim,
            field_name,
            surrogate.as_u32(),
            pk_bytes,
            super::entry::encode_provenance(provenance),
        ),
        VectorOp::BatchInsert {
            collection,
            vectors,
            dim,
            surrogates,
        } => batch_insert(collection.as_str(), vectors, *dim, surrogates),
        VectorOp::Delete {
            collection,
            vector_id,
        } => delete(collection.as_str(), *vector_id),
        VectorOp::SetParams {
            collection,
            field_name,
            dim,
            m,
            ef_construction,
            metric,
            index_type,
            pq_m,
            ivf_cells,
            ivf_nprobe,
        } => set_params(SetParamsFields {
            collection: collection.as_str(),
            field_name,
            dim: *dim,
            m: *m,
            ef_construction: *ef_construction,
            metric,
            index_type,
            pq_m: *pq_m,
            ivf_cells: *ivf_cells,
            ivf_nprobe: *ivf_nprobe,
        }),
        VectorOp::SparseInsert {
            collection,
            field_name,
            doc_id,
            entries,
        } => ReplicatedWrite::SparseInsert {
            collection: collection.as_str().to_owned(),
            field_name: field_name.to_owned(),
            doc_id: doc_id.to_owned(),
            entries: entries.clone(),
        },
        VectorOp::SparseDelete {
            collection,
            field_name,
            doc_id,
        } => ReplicatedWrite::SparseDelete {
            collection: collection.as_str().to_owned(),
            field_name: field_name.to_owned(),
            doc_id: doc_id.to_owned(),
        },
        VectorOp::MultiVectorInsert {
            collection,
            field_name,
            document_surrogate,
            pk_bytes,
            vectors,
            count,
            dim,
        } => ReplicatedWrite::MultiVectorInsert {
            collection: collection.as_str().to_owned(),
            field_name: field_name.to_owned(),
            // All `count` vectors are bound to this one leader-assigned
            // surrogate; carried verbatim so every replica shares the same
            // document identity instead of re-allocating. Followers bind it
            // by `pk_bytes` when present, else by its own self-key.
            document_surrogate: document_surrogate.as_u32(),
            pk_bytes: pk_bytes.clone(),
            vectors: vectors.clone(),
            count: *count,
            dim: *dim,
        },
        VectorOp::MultiVectorDelete {
            collection,
            field_name,
            document_surrogate,
        } => ReplicatedWrite::MultiVectorDelete {
            collection: collection.as_str().to_owned(),
            field_name: field_name.to_owned(),
            document_surrogate: document_surrogate.as_u32(),
        },
        VectorOp::DeleteBySurrogate {
            collection,
            surrogate,
            field_name,
            provenance,
        } => ReplicatedWrite::DeleteBySurrogate {
            collection: collection.as_str().to_owned(),
            surrogate: surrogate.map(|s| s.as_u32()),
            field_name: field_name.to_owned(),
            provenance: super::entry::encode_provenance(provenance),
        },
        // The write check is not carried: `ReplicableWrite` already proved
        // it decided, and a follower has no identity to re-judge it with.
        VectorOp::DirectUpsert {
            collection,
            field,
            surrogate,
            pk_bytes,
            vector,
            payload,
            quantization,
            storage_dtype,
            payload_indexes,
            returning,
            rls_filters,
            on_conflict_updates,
            rls_write_check: _,
        } => direct_write(DirectWriteFields {
            collection: collection.as_str(),
            field,
            surrogate: *surrogate,
            pk_bytes,
            vector,
            payload,
            quantization: *quantization,
            storage_dtype: *storage_dtype,
            payload_indexes,
            intent: VectorDirectWriteIntent::Upsert,
            on_conflict_updates,
            returning,
            rls_filters,
        })?,
        VectorOp::DirectInsert {
            collection,
            field,
            surrogate,
            pk_bytes,
            vector,
            payload,
            quantization,
            storage_dtype,
            payload_indexes,
            returning,
            rls_filters,
        } => direct_write(DirectWriteFields {
            collection: collection.as_str(),
            field,
            surrogate: *surrogate,
            pk_bytes,
            vector,
            payload,
            quantization: *quantization,
            storage_dtype: *storage_dtype,
            payload_indexes,
            intent: VectorDirectWriteIntent::Insert,
            on_conflict_updates: &[],
            returning,
            rls_filters,
        })?,
        VectorOp::DirectInsertIfAbsent {
            collection,
            field,
            surrogate,
            pk_bytes,
            vector,
            payload,
            quantization,
            storage_dtype,
            payload_indexes,
            returning,
            rls_filters,
        } => direct_write(DirectWriteFields {
            collection: collection.as_str(),
            field,
            surrogate: *surrogate,
            pk_bytes,
            vector,
            payload,
            quantization: *quantization,
            storage_dtype: *storage_dtype,
            payload_indexes,
            intent: VectorDirectWriteIntent::InsertIfAbsent,
            on_conflict_updates: &[],
            returning,
            rls_filters,
        })?,
        // A page replicates only as the `ResolvedDirectWrite` it resolves
        // to, so no follower judges existence again.
        VectorOp::DirectBatchWrite { collection, .. } => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "a vector-primary page for '{}' reached replication unresolved; every page \
                     resolves to the rows it stores before it is proposed",
                    collection.as_str()
                ),
            });
        }
        VectorOp::DirectDelete {
            collection,
            field,
            targets,
            returning,
            rls_filters,
            rls_write_check: _,
        } => ReplicatedWrite::VectorDirectDelete {
            collection: collection.as_str().to_owned(),
            field: field.to_owned(),
            rows: logged_rows(collection.as_str(), targets)?.to_vec(),
            returning: super::entry::encode_returning(returning),
            rls_filters: rls_filters.clone(),
        },
        VectorOp::DirectTruncate {
            collection,
            field,
            restart_identity,
        } => ReplicatedWrite::VectorDirectTruncate {
            collection: collection.as_str().to_owned(),
            field: field.to_owned(),
            restart_identity: *restart_identity,
        },
        VectorOp::DirectUpdate {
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
            rls_write_check: _,
        } => {
            check_logged_patch(collection.as_str(), payload_patch)?;
            ReplicatedWrite::VectorDirectUpdate {
                collection: collection.as_str().to_owned(),
                field: field.to_owned(),
                rows: logged_rows(collection.as_str(), targets)?.to_vec(),
                new_vector: new_vector.clone(),
                payload_patch: payload_patch.clone(),
                quantization: *quantization,
                storage_dtype: *storage_dtype,
                payload_indexes: payload_indexes.clone(),
                returning: super::entry::encode_returning(returning),
                rls_filters: rls_filters.clone(),
            }
        }
        VectorOp::DropIndex {
            collection,
            field_name,
        } => ReplicatedWrite::DropVectorIndex {
            collection: collection.as_str().to_owned(),
            field_name: field_name.to_owned(),
        },
        // Verdict is already on the plan (`RlsWriteCheck::DecidedEarlierInRequest`),
        // so nothing to re-decide here; decode stamps `already_decided_elsewhere()`.
        VectorOp::ResolvedDirectWrite {
            collection,
            field,
            quantization,
            storage_dtype,
            payload_indexes,
            mutations,
            response_payload,
            rls_write_check: _,
        } => ReplicatedWrite::VectorResolvedDirectWrite {
            collection: collection.as_str().to_owned(),
            field: field.to_owned(),
            quantization: *quantization,
            storage_dtype: *storage_dtype,
            payload_indexes: payload_indexes.clone(),
            mutations: mutations.clone(),
            response_payload: response_payload.clone(),
        },
        // Read-only: the write it decides is proposed separately.
        VectorOp::ResolveDirectWrite(_)
        | VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::QueryStats { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. } => return Ok(None),
    }))
}

/// Fields shared by the three insert-family ops, bundled so [`direct_write`]
/// stays under the `too_many_arguments` clippy threshold.
struct DirectWriteFields<'a> {
    collection: &'a str,
    field: &'a str,
    surrogate: Surrogate,
    pk_bytes: &'a [u8],
    vector: &'a [f32],
    payload: &'a [u8],
    quantization: nodedb_types::VectorQuantization,
    storage_dtype: nodedb_types::VectorStorageDtype,
    payload_indexes: &'a [(String, nodedb_types::PayloadIndexKind)],
    intent: VectorDirectWriteIntent,
    on_conflict_updates: &'a [(String, UpdateValue)],
    returning: &'a Option<ReturningSpec>,
    rls_filters: &'a [u8],
}

fn direct_write(f: DirectWriteFields<'_>) -> crate::Result<ReplicatedWrite> {
    check_logged_patch(f.collection, f.on_conflict_updates)?;
    Ok(ReplicatedWrite::DirectUpsert {
        collection: f.collection.to_owned(),
        field: f.field.to_owned(),
        surrogate: f.surrogate.as_u32(),
        pk_bytes: f.pk_bytes.to_vec(),
        vector: f.vector.to_vec(),
        payload: f.payload.to_vec(),
        quantization: f.quantization,
        storage_dtype: f.storage_dtype,
        payload_indexes: f.payload_indexes.to_vec(),
        intent: f.intent,
        on_conflict_updates: f.on_conflict_updates.to_vec(),
        returning: super::entry::encode_returning(f.returning),
        rls_filters: f.rls_filters.to_vec(),
    })
}

pub(super) fn insert(
    collection: &str,
    vector: &[f32],
    dim: usize,
    field_name: &str,
    surrogate: u32,
    pk_bytes: &Option<Vec<u8>>,
    provenance: Option<Vec<u8>>,
) -> ReplicatedWrite {
    ReplicatedWrite::VectorInsert {
        collection: collection.to_owned(),
        vector: vector.to_vec(),
        dim,
        field_name: field_name.to_owned(),
        // Carry the leader-assigned surrogate verbatim. Followers bind
        // (never re-allocate) by `pk_bytes` when present, else by the
        // surrogate's own self-key.
        surrogate,
        pk_bytes: pk_bytes.clone(),
        provenance,
    }
}

pub(super) fn batch_insert(
    collection: &str,
    vectors: &[Vec<f32>],
    dim: usize,
    surrogates: &[Surrogate],
) -> ReplicatedWrite {
    ReplicatedWrite::VectorBatchInsert {
        collection: collection.to_owned(),
        vectors: vectors.to_vec(),
        dim,
        surrogates: surrogates.iter().map(|s| s.as_u32()).collect(),
    }
}

pub(super) fn delete(collection: &str, vector_id: u32) -> ReplicatedWrite {
    ReplicatedWrite::VectorDelete {
        collection: collection.to_owned(),
        vector_id,
    }
}

/// Fields of `VectorOp::SetParams`, bundled so [`set_params`] stays under the
/// `too_many_arguments` clippy threshold.
pub(super) struct SetParamsFields<'a> {
    pub(super) collection: &'a str,
    pub(super) field_name: &'a str,
    pub(super) dim: usize,
    pub(super) m: usize,
    pub(super) ef_construction: usize,
    pub(super) metric: &'a str,
    pub(super) index_type: &'a str,
    pub(super) pq_m: usize,
    pub(super) ivf_cells: usize,
    pub(super) ivf_nprobe: usize,
}

pub(super) fn set_params(f: SetParamsFields) -> ReplicatedWrite {
    ReplicatedWrite::SetVectorParams {
        collection: f.collection.to_owned(),
        field_name: f.field_name.to_owned(),
        dim: f.dim,
        m: f.m,
        ef_construction: f.ef_construction,
        metric: f.metric.to_owned(),
        index_type: f.index_type.to_owned(),
        pq_m: f.pq_m,
        ivf_cells: f.ivf_cells,
        ivf_nprobe: f.ivf_nprobe,
    }
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
