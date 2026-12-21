// SPDX-License-Identifier: BUSL-1.1

//! Decode `ReplicatedWrite` variants that produce `PhysicalPlan::Vector`.
//!
//! Every surrogate is rebuilt verbatim from the record; `entry.rs` binds the
//! whole plan afterwards (a headless row self-keys there).

use super::super::decode_sync_engines;
use super::super::types::ReplicatedWrite;
use super::ctx::DecodeCtx;
use crate::bridge::envelope::PhysicalPlan;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::VectorOp;
use nodedb_types::Surrogate;

/// Decode the full `ReplicatedWrite::Vector*` variant group: the four
/// original write shapes (`VectorInsert` / `VectorBatchInsert` /
/// `VectorDelete` / `SetVectorParams`) plus the six sparse / multi-vector /
/// direct-upsert / delete-by-surrogate additions, each delegated to its own
/// function below.
///
/// Delegated from `decode/entry.rs`'s single grouped match arm (all ten
/// `Vector*` patterns dispatch here) so that dispatcher stays under the file
/// size limit. `write` is guaranteed by that caller to already be one of
/// these ten variants — every other `ReplicatedWrite` variant is handled by
/// its own arm in `decode/entry.rs`'s exhaustive match and never reaches
/// here; the trailing arm below exists only because `write`'s static type is
/// the full enum, mirroring how `decode/entry.rs` itself handles `ArrayOp` /
/// `ArraySchema` reaching `to_physical_plan` (an internal dispatch-contract
/// violation, not a reachable production state).
pub(super) fn decode_arm(ctx: &DecodeCtx, write: &ReplicatedWrite) -> crate::Result<PhysicalPlan> {
    let database_id = ctx.database_id;
    match write {
        ReplicatedWrite::VectorInsert {
            collection,
            vector,
            dim,
            field_name,
            surrogate,
            pk_bytes,
            provenance,
        } => insert(
            database_id,
            InsertFields {
                collection,
                vector,
                dim: *dim,
                field_name,
                surrogate: *surrogate,
                pk_bytes,
                provenance,
            },
        ),
        ReplicatedWrite::VectorBatchInsert {
            collection,
            vectors,
            dim,
            surrogates,
        } => batch_insert(database_id, collection, vectors, *dim, surrogates),
        ReplicatedWrite::VectorDelete {
            collection,
            vector_id,
        } => delete(database_id, collection, *vector_id),
        ReplicatedWrite::SetVectorParams {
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
        } => set_params(
            database_id,
            SetParamsFields {
                collection,
                field_name,
                dim: *dim,
                m: *m,
                ef_construction: *ef_construction,
                metric,
                index_type,
                pq_m: *pq_m,
                ivf_cells: *ivf_cells,
                ivf_nprobe: *ivf_nprobe,
            },
        ),
        ReplicatedWrite::DropVectorIndex {
            collection,
            field_name,
        } => drop_index(database_id, collection, field_name),
        ReplicatedWrite::SparseInsert {
            collection,
            field_name,
            doc_id,
            entries,
        } => sparse_insert(database_id, collection, field_name, doc_id, entries),
        ReplicatedWrite::SparseDelete {
            collection,
            field_name,
            doc_id,
        } => sparse_delete(database_id, collection, field_name, doc_id),
        ReplicatedWrite::MultiVectorInsert {
            collection,
            field_name,
            document_surrogate,
            pk_bytes,
            vectors,
            count,
            dim,
        } => multi_vector_insert(
            database_id,
            MultiVectorInsertFields {
                collection,
                field_name,
                document_surrogate: *document_surrogate,
                pk_bytes,
                vectors,
                count: *count,
                dim: *dim,
            },
        ),
        ReplicatedWrite::MultiVectorDelete {
            collection,
            field_name,
            document_surrogate,
        } => multi_vector_delete(database_id, collection, field_name, *document_surrogate),
        ReplicatedWrite::DeleteBySurrogate {
            collection,
            surrogate,
            field_name,
            provenance,
        } => delete_by_surrogate(database_id, collection, *surrogate, field_name, provenance),
        ReplicatedWrite::DirectUpsert {
            collection,
            field,
            surrogate,
            pk_bytes,
            vector,
            payload,
            quantization,
            storage_dtype,
            payload_indexes,
            intent,
            on_conflict_updates,
            returning,
            rls_filters,
        } => super::vector_direct::direct_upsert(
            database_id,
            super::vector_direct::DirectUpsertFields {
                collection,
                field,
                surrogate: *surrogate,
                pk_bytes,
                vector,
                payload,
                quantization: *quantization,
                storage_dtype: *storage_dtype,
                payload_indexes,
                intent: *intent,
                on_conflict_updates,
                returning: decode_sync_engines::decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::VectorDirectDelete {
            collection,
            field,
            rows,
            returning,
            rls_filters,
        } => super::vector_direct::direct_delete(
            database_id,
            collection,
            field,
            rows,
            decode_sync_engines::decode_returning(returning)?,
            rls_filters,
        ),
        ReplicatedWrite::VectorDirectTruncate {
            collection,
            field,
            restart_identity,
        } => {
            super::vector_direct::direct_truncate(database_id, collection, field, *restart_identity)
        }
        ReplicatedWrite::VectorDirectUpdate {
            collection,
            field,
            rows,
            new_vector,
            payload_patch,
            quantization,
            storage_dtype,
            payload_indexes,
            returning,
            rls_filters,
        } => super::vector_direct::direct_update(
            database_id,
            super::vector_direct::DirectUpdateFields {
                collection,
                field,
                rows,
                new_vector,
                payload_patch,
                quantization: *quantization,
                storage_dtype: *storage_dtype,
                payload_indexes,
                returning: decode_sync_engines::decode_returning(returning)?,
                rls_filters,
            },
        ),
        ReplicatedWrite::VectorResolvedDirectWrite {
            collection,
            field,
            quantization,
            storage_dtype,
            payload_indexes,
            mutations,
            response_payload,
        } => super::vector_direct::resolved_direct_write(
            database_id,
            super::vector_direct::ResolvedDirectWriteFields {
                collection,
                field,
                quantization: *quantization,
                storage_dtype: *storage_dtype,
                payload_indexes,
                mutations,
                response_payload,
            },
        ),
        _ => Err(crate::Error::Internal {
            detail: "vector::decode_arm called with a non-Vector ReplicatedWrite variant \
                (dispatch bug in decode/entry.rs's grouped Vector match arm)"
                .into(),
        }),
    }
}

/// Fields of the `VectorInsert` wire variant, bundled so [`insert`] stays
/// under the `too_many_arguments` clippy threshold.
pub(super) struct InsertFields<'a> {
    pub(super) collection: &'a str,
    pub(super) vector: &'a [f32],
    pub(super) dim: usize,
    pub(super) field_name: &'a str,
    pub(super) surrogate: u32,
    pub(super) pk_bytes: &'a Option<Vec<u8>>,
    pub(super) provenance: &'a Option<Vec<u8>>,
}

pub(super) fn insert(database_id: DatabaseId, f: InsertFields) -> crate::Result<PhysicalPlan> {
    let provenance = decode_sync_engines::decode_provenance(f.provenance)?;
    Ok(PhysicalPlan::Vector(VectorOp::Insert {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            f.collection.to_owned(),
        )?,
        vector: f.vector.to_vec(),
        dim: f.dim,
        field_name: f.field_name.to_owned(),
        surrogate: Surrogate::new(f.surrogate),
        pk_bytes: f.pk_bytes.clone(),
        provenance,
    }))
}

pub(super) fn batch_insert(
    database_id: DatabaseId,
    collection: &str,
    vectors: &[Vec<f32>],
    dim: usize,
    surrogates: &[u32],
) -> crate::Result<PhysicalPlan> {
    // The carried surrogate vector MUST be 1:1 with the vectors.
    // A mismatch is a corrupt/incompatible entry — fail loud rather
    // than truncate or zip-shorten (which silently drops rows
    // or mis-binds identities).
    if surrogates.len() != vectors.len() {
        return Err(crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!(
                "VectorBatchInsert surrogate/vector count mismatch: {} surrogates, {} vectors",
                surrogates.len(),
                vectors.len()
            ),
        });
    }
    let surrogates: Vec<Surrogate> = surrogates.iter().map(|&raw| Surrogate::new(raw)).collect();
    Ok(PhysicalPlan::Vector(VectorOp::BatchInsert {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        vectors: vectors.to_vec(),
        dim,
        surrogates,
    }))
}

pub(super) fn delete(
    database_id: DatabaseId,
    collection: &str,
    vector_id: u32,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::Delete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        vector_id,
    }))
}

/// Fields of the `SetVectorParams` wire variant, bundled so [`set_params`]
/// stays under the `too_many_arguments` clippy threshold.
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

pub(super) fn set_params(
    database_id: DatabaseId,
    f: SetParamsFields,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::SetParams {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            f.collection.to_owned(),
        )?,
        field_name: f.field_name.to_owned(),
        dim: f.dim,
        m: f.m,
        ef_construction: f.ef_construction,
        metric: f.metric.to_owned(),
        index_type: f.index_type.to_owned(),
        pq_m: f.pq_m,
        ivf_cells: f.ivf_cells,
        ivf_nprobe: f.ivf_nprobe,
    }))
}

pub(super) fn drop_index(
    database_id: DatabaseId,
    collection: &str,
    field_name: &str,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::DropIndex {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        field_name: field_name.to_owned(),
    }))
}

pub(super) fn sparse_insert(
    database_id: DatabaseId,
    collection: &str,
    field_name: &str,
    doc_id: &str,
    entries: &[(u32, f32)],
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::SparseInsert {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        field_name: field_name.to_owned(),
        doc_id: doc_id.to_owned(),
        entries: entries.to_vec(),
    }))
}

pub(super) fn sparse_delete(
    database_id: DatabaseId,
    collection: &str,
    field_name: &str,
    doc_id: &str,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::SparseDelete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        field_name: field_name.to_owned(),
        doc_id: doc_id.to_owned(),
    }))
}

/// Fields of the `MultiVectorInsert` wire variant, bundled so
/// [`multi_vector_insert`] stays under the `too_many_arguments` clippy
/// threshold.
pub(super) struct MultiVectorInsertFields<'a> {
    pub(super) collection: &'a str,
    pub(super) field_name: &'a str,
    pub(super) document_surrogate: u32,
    pub(super) pk_bytes: &'a Option<Vec<u8>>,
    pub(super) vectors: &'a [f32],
    pub(super) count: usize,
    pub(super) dim: usize,
}

pub(super) fn multi_vector_insert(
    database_id: DatabaseId,
    f: MultiVectorInsertFields<'_>,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            f.collection.to_owned(),
        )?,
        field_name: f.field_name.to_owned(),
        document_surrogate: Surrogate::new(f.document_surrogate),
        pk_bytes: f.pk_bytes.clone(),
        vectors: f.vectors.to_vec(),
        count: f.count,
        dim: f.dim,
    }))
}

pub(super) fn multi_vector_delete(
    database_id: DatabaseId,
    collection: &str,
    field_name: &str,
    document_surrogate: u32,
) -> crate::Result<PhysicalPlan> {
    Ok(PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        field_name: field_name.to_owned(),
        // Deletes an already-bound identity; nothing to bind.
        document_surrogate: Surrogate::new(document_surrogate),
    }))
}

pub(super) fn delete_by_surrogate(
    database_id: DatabaseId,
    collection: &str,
    surrogate: Option<u32>,
    field_name: &str,
    provenance: &Option<Vec<u8>>,
) -> crate::Result<PhysicalPlan> {
    let provenance = decode_sync_engines::decode_provenance(provenance)?;
    Ok(PhysicalPlan::Vector(VectorOp::DeleteBySurrogate {
        collection: nodedb_types::QualifiedCollection::from_stored(
            database_id,
            collection.to_owned(),
        )?,
        // Deletes an already-bound identity, or none; no re-binding needed.
        surrogate: surrogate.map(Surrogate::new),
        field_name: field_name.to_owned(),
        provenance,
    }))
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
