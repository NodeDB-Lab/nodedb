// SPDX-License-Identifier: BUSL-1.1

//! Vector-primary serializer for transaction resolve. Overlay-driven.
//!
//! A vector-primary direct write (`DirectInsert`, `DirectInsertIfAbsent`,
//! `DirectUpsert`, `DirectUpdate`, `DirectDelete`, `DirectTruncate`) stages
//! the row it leaves behind per surrogate: a [`StagedVectorRow`] holding the
//! vector and the exact sidecar bytes, or a tombstone. An `ON CONFLICT DO
//! UPDATE` stages the merged sidecar and an UPDATE stages the patched one.
//! That staged row is what the transaction's own reads showed, so the redo
//! carries it verbatim as one or more `VectorResolvedDirectWrite` records per
//! collection, the record the governed autocommit path already ships. Replay
//! installs each row through the same apply and never re-runs a merge or a
//! patch against the replaying node's state.
//!
//! * A staged row → `VectorResolvedMutation::Upsert` with the staged vector
//!   and sidecar. `old_payload` is the base sidecar the row replaces, `None`
//!   when no base row is bound.
//! * A staged tombstone of a bound base row → `VectorResolvedMutation::Delete`.
//!   A tombstone of a row the transaction itself inserted emits nothing.
//! * A staged TRUNCATE → the `VectorDirectTruncate` record ahead of the rows.
//!
//! Rows are emitted in surrogate order within each phase (deletes before
//! upserts when bounded), so two resolves of one transaction produce
//! byte-identical records.
//!
//! Session and Calvin transactions stage every direct write, so both
//! resolve here.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::VectorResolvedMutation;
use nodedb_types::{PayloadIndexKind, Surrogate, VectorQuantization, VectorStorageDtype};
use nodedb_wal::record::RecordType;

use super::sink::OpSink;
use super::vector_primary_chunk::{VectorResolvedChunkWriter, VectorResolvedTarget};
use crate::control::server::wal_dispatch::encode_vector_direct_truncate_payload;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{Staged, StagedVectorRow, TxnOverlay};
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoSubRecord;

/// The index settings a direct insert-family or update plan carries.
#[derive(Clone)]
pub(super) struct VectorPrimarySpec {
    pub quantization: VectorQuantization,
    pub storage_dtype: VectorStorageDtype,
    pub payload_indexes: Vec<(String, PayloadIndexKind)>,
}

/// What the plans say about one vector-primary collection the transaction
/// wrote.
#[derive(Default)]
pub(super) struct VectorPrimaryWrites {
    pub field: String,
    /// `None` when only DELETE / TRUNCATE plans named the collection.
    pub spec: Option<VectorPrimarySpec>,
    /// The declared primary-key bytes each inserted surrogate carried.
    pub pk_by_surrogate: BTreeMap<u32, Vec<u8>>,
}

/// Vector-primary collections a transaction wrote, keyed by collection.
pub(super) type VectorPrimaryCollections = BTreeMap<String, VectorPrimaryWrites>;

/// Record one vector-primary direct write against its collection. `spec` is
/// the index settings an insert-family or update plan carries. `pk` is the
/// surrogate and declared primary-key bytes an insert-family plan carries.
pub(super) fn note_direct_write(
    collections: &mut VectorPrimaryCollections,
    collection: &str,
    field: &str,
    spec: Option<VectorPrimarySpec>,
    pk: Option<(Surrogate, &[u8])>,
) {
    let writes = collections.entry(collection.to_string()).or_default();
    if writes.field.is_empty() {
        writes.field = field.to_string();
    }
    if writes.spec.is_none() {
        writes.spec = spec;
    }
    if let Some((surrogate, pk_bytes)) = pk {
        writes
            .pk_by_surrogate
            .entry(surrogate.as_u32())
            .or_insert_with(|| pk_bytes.to_vec());
    }
}

impl CoreLoop {
    /// Append the truncate record (when the transaction truncated the
    /// collection) and the collection's `VectorResolvedDirectWrite`
    /// sub-records to `ops`. Reads base by `&` only.
    ///
    /// When `budget` is `Some(max_bytes)`, emits `Delete` mutations before
    /// `Upsert` mutations and splits chunks to stay within `max_bytes`.
    pub(super) fn serialize_vector_primary_collection(
        &self,
        overlay: &TxnOverlay,
        coll_key: &(DatabaseId, TenantId, String),
        writes: &VectorPrimaryWrites,
        ops: &mut dyn OpSink,
        budget: Option<usize>,
    ) -> crate::Result<()> {
        let (database_id, tid, collection) =
            (coll_key.0.as_u64(), coll_key.1.as_u64(), &coll_key.2);
        let truncated = overlay.is_truncated(coll_key);
        if truncated {
            ops.push(RedoSubRecord {
                record_type: RecordType::VectorDirectTruncate as u32,
                payload: encode_vector_direct_truncate_payload(collection, &writes.field)?,
            });
        }

        let spec = resolve_primary_spec(overlay, coll_key, collection, writes)?;
        let target = VectorResolvedTarget {
            collection,
            field: &writes.field,
            quantization: spec.quantization,
            storage_dtype: spec.storage_dtype,
            payload_indexes: &spec.payload_indexes,
        };
        let mut writer = VectorResolvedChunkWriter::new(target, budget)?;
        let index_key = CoreLoop::vector_index_key(database_id, tid, collection, &writes.field);
        let read_base =
            |surrogate_u32: u32, surrogate: Surrogate| -> crate::Result<Option<Vec<u8>>> {
                if truncated || self.vector_direct_node(&index_key, surrogate).is_none() {
                    return Ok(None);
                }
                Ok(Some(
                    self.vector_sidecar_bytes(database_id, tid, collection, surrogate)
                        .map_err(|e| crate::Error::Internal {
                            detail: format!(
                                "vector-primary resolve of '{collection}': base sidecar of \
                             surrogate {surrogate_u32}: {e:?}"
                            ),
                        })?
                        .unwrap_or_default(),
                ))
            };
        let build_upsert = |surrogate_u32: u32,
                            surrogate: Surrogate,
                            body: &[u8]|
         -> crate::Result<VectorResolvedMutation> {
            let row = StagedVectorRow::from_bytes(body)?;
            let old_payload = read_base(surrogate_u32, surrogate)?;
            Ok(VectorResolvedMutation::Upsert {
                surrogate,
                pk_bytes: writes
                    .pk_by_surrogate
                    .get(&surrogate_u32)
                    .cloned()
                    .unwrap_or_default(),
                vector: row.vector,
                payload: row.sidecar,
                old_payload,
            })
        };

        let emit_delete = |surrogate_u32: u32,
                           surrogate: Surrogate,
                           writer: &mut VectorResolvedChunkWriter<'_>,
                           ops: &mut dyn OpSink|
         -> crate::Result<()> {
            if let Some(old_payload) = read_base(surrogate_u32, surrogate)? {
                writer.push(
                    VectorResolvedMutation::Delete {
                        surrogate,
                        old_payload,
                    },
                    ops,
                )?;
            }
            Ok(())
        };

        if budget.is_none() {
            for item in overlay.iter_for_collection(coll_key) {
                let (surrogate_u32, staged) = item?;
                let surrogate = Surrogate::new(surrogate_u32);
                match &*staged {
                    Staged::Put(body) => {
                        writer.push(build_upsert(surrogate_u32, surrogate, body)?, ops)?;
                    }
                    Staged::Tombstone => {
                        emit_delete(surrogate_u32, surrogate, &mut writer, ops)?;
                    }
                }
            }
            return writer.flush(ops);
        }

        // Bounded resolves emit Deletes before Upserts across chunks.
        let mut has_puts = truncated;
        if !truncated {
            for item in overlay.iter_for_collection(coll_key) {
                let (surrogate_u32, staged) = item?;
                match &*staged {
                    Staged::Put(_) => has_puts = true,
                    Staged::Tombstone => {
                        emit_delete(
                            surrogate_u32,
                            Surrogate::new(surrogate_u32),
                            &mut writer,
                            ops,
                        )?;
                    }
                }
            }
        }
        if has_puts {
            for item in overlay.iter_for_collection(coll_key) {
                let (surrogate_u32, staged) = item?;
                if let Staged::Put(body) = &*staged {
                    let surrogate = Surrogate::new(surrogate_u32);
                    writer.push(build_upsert(surrogate_u32, surrogate, body)?, ops)?;
                }
            }
        }
        writer.flush(ops)
    }
}

fn resolve_primary_spec(
    overlay: &TxnOverlay,
    coll_key: &(DatabaseId, TenantId, String),
    collection: &str,
    writes: &VectorPrimaryWrites,
) -> crate::Result<VectorPrimarySpec> {
    if let Some(spec) = &writes.spec {
        return Ok(spec.clone());
    }
    for item in overlay.iter_for_collection(coll_key) {
        let (_, staged) = item?;
        if matches!(&*staged, Staged::Put(_)) {
            return Err(crate::Error::Internal {
                detail: format!(
                    "vector-primary resolve of '{collection}': a staged row has no \
                     insert or update plan carrying its index settings"
                ),
            });
        }
    }
    Ok(VectorPrimarySpec {
        quantization: VectorQuantization::default(),
        storage_dtype: VectorStorageDtype::default(),
        payload_indexes: Vec::new(),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_physical::physical_plan::{VectorDirectWriteIntent, VectorOp};
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, RowIdentity, Value};

    use super::super::sink::{RedoSink, drain_spill_ops};
    use super::*;
    use crate::control::server::wal_dispatch::VectorResolvedDirectWriteRecord;
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;

    const TID: u64 = 1;

    fn vp_key() -> (DatabaseId, TenantId, String) {
        (DatabaseId::DEFAULT, TenantId::new(TID), "vp".to_string())
    }

    fn sidecar_bytes(label: &str, n: i64) -> Vec<u8> {
        let map = HashMap::from([
            ("label".to_string(), Value::String(label.into())),
            ("n".to_string(), Value::Integer(n)),
        ]);
        zerompk::to_msgpack_vec(&map).expect("encode sidecar")
    }

    fn seed_base_row(core: &mut CoreLoop, surrogate: u32, vec: &[f32], payload: &[u8]) {
        let task = make_default_task();
        let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
            task: &task,
            tid: TID,
            collection: "vp",
            field: "emb",
            surrogate: Surrogate::new(surrogate),
            vector: vec,
            payload,
            quantization: VectorQuantization::None,
            storage_dtype: VectorStorageDtype::F32,
            payload_indexes: &[],
            intent: VectorDirectWriteIntent::Upsert,
            on_conflict_updates: &[],
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        });
        assert_eq!(resp.status, crate::bridge::envelope::Status::Ok);
    }

    fn decode_vp(op: &RedoSubRecord) -> Vec<VectorResolvedMutation> {
        assert_eq!(op.record_type, RecordType::VectorResolvedDirectWrite as u32);
        zerompk::from_msgpack::<VectorResolvedDirectWriteRecord>(&op.payload)
            .expect("decode vector resolved record")
            .5
    }

    #[test]
    fn a_small_budget_splits_staged_rows_and_orders_deletes_before_upserts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut src, _tx, _rx) = make_core_with_dir(dir.path());
        let dst_dir = tempfile::tempdir().expect("tempdir");
        let (mut dst, _tx2, _rx2) = make_core_with_dir(dst_dir.path());
        for s in 1..=6u32 {
            let v = [s as f32, 0.5, 1.5, 2.5];
            let p = sidecar_bytes(&format!("base_{s}"), s as i64);
            seed_base_row(&mut src, s, &v, &p);
            seed_base_row(&mut dst, s, &v, &p);
        }

        let mut overlay = TxnOverlay::new();
        let mut writes = VectorPrimaryWrites {
            field: "emb".to_string(),
            spec: Some(VectorPrimarySpec {
                quantization: VectorQuantization::None,
                storage_dtype: VectorStorageDtype::F32,
                payload_indexes: Vec::new(),
            }),
            pk_by_surrogate: BTreeMap::new(),
        };
        for s in 1..=3u32 {
            overlay
                .insert_tombstone(vp_key(), s, &RowIdentity::for_surrogate(Surrogate::new(s)))
                .unwrap();
        }
        for s in 4..=12u32 {
            let body = StagedVectorRow {
                vector: vec![s as f32, 1.0, 2.0, 3.0],
                sidecar: sidecar_bytes(&format!("staged_row_{s:02}"), s as i64 * 10),
            }
            .to_bytes()
            .unwrap();
            overlay
                .insert_put(
                    vp_key(),
                    s,
                    &RowIdentity::for_surrogate(Surrogate::new(s)),
                    body,
                )
                .unwrap();
            writes
                .pk_by_surrogate
                .insert(s, format!("k{s}").into_bytes());
        }

        let spill_dir = tempfile::tempdir().expect("tempdir");
        let mut sink = RedoSink::spill(&spill_dir.path().join("resolve"), 256, None);
        let budget = sink.sub_record_budget();
        src.serialize_vector_primary_collection(&overlay, &vp_key(), &writes, &mut sink, budget)
            .expect("serialize bounded");
        let ops = drain_spill_ops(sink, 256);
        assert!(
            ops.len() > 3,
            "expected multiple bounded chunks, got {}",
            ops.len()
        );

        let mut saw_upsert = false;
        let mut deleted = Vec::new();
        let mut upserted = Vec::new();
        for mutation in ops.iter().flat_map(decode_vp) {
            match mutation {
                VectorResolvedMutation::Delete { surrogate, .. } => {
                    assert!(!saw_upsert, "deletes must precede upserts");
                    deleted.push(surrogate.as_u32());
                }
                VectorResolvedMutation::Upsert { surrogate, .. } => {
                    saw_upsert = true;
                    upserted.push(surrogate.as_u32());
                }
                other => panic!("unexpected variant {other:?}"),
            }
        }
        assert_eq!(deleted, vec![1, 2, 3]);
        assert_eq!(upserted, (4..=12).collect::<Vec<_>>());

        let tombstones = nodedb_wal::TombstoneSet::new();
        // Replay each chunk twice to check chunk-level idempotency.
        for pass in 0..2 {
            for op in &ops {
                assert!(
                    dst.replay_vector_resolved_direct_write(&op.payload, TID, 0, 20, &tombstones),
                    "replay pass {pass} succeeded"
                );
            }
        }
        let idx = CoreLoop::vector_index_key(0, TID, "vp", "emb");
        let coll = dst.vector_collections.get(&idx).expect("index present");
        for s in 1..=3 {
            assert!(coll.vector_for_surrogate(Surrogate::new(s)).is_none());
        }
        for s in 4..=12 {
            assert_eq!(
                coll.vector_for_surrogate(Surrogate::new(s)),
                Some(vec![s as f32, 1.0, 2.0, 3.0])
            );
            let actual = dst
                .vector_sidecar_bytes(0, TID, "vp", Surrogate::new(s))
                .expect("sidecar")
                .expect("sidecar present");
            assert_eq!(
                nodedb_types::value_from_msgpack(&actual).expect("decode actual sidecar"),
                nodedb_types::value_from_msgpack(&sidecar_bytes(
                    &format!("staged_row_{s:02}"),
                    s as i64 * 10
                ))
                .expect("decode expected sidecar")
            );
        }
    }

    #[test]
    fn vector_op_resolved_direct_write_splits_deletes_before_other_mutations() {
        let mut mutations = Vec::new();
        for s in 1..=10u32 {
            mutations.push(VectorResolvedMutation::Upsert {
                surrogate: Surrogate::new(s),
                pk_bytes: vec![b'k', s as u8],
                vector: vec![s as f32; 4],
                payload: sidecar_bytes(&format!("u_{s}"), s as i64),
                old_payload: None,
            });
            if s % 3 == 0 {
                mutations.push(VectorResolvedMutation::Delete {
                    surrogate: Surrogate::new(100 + s),
                    old_payload: sidecar_bytes(&format!("del_{s}"), s as i64),
                });
            }
        }
        let vop = VectorOp::ResolvedDirectWrite {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vp"),
            field: "emb".to_string(),
            quantization: VectorQuantization::None,
            storage_dtype: VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            mutations,
            response_payload: Vec::new(),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        };
        let spill_dir = tempfile::tempdir().expect("tempdir");
        let mut sink = RedoSink::spill(&spill_dir.path().join("resolve"), 256, None);
        let budget = sink.sub_record_budget();
        let mut collections = VectorPrimaryCollections::new();
        super::super::vector::serialize_vector_op(&vop, &mut sink, &mut collections, budget)
            .expect("serialize resolved direct write");
        let ops = drain_spill_ops(sink, 256);
        assert!(ops.len() > 2);

        let flattened: Vec<_> = ops.iter().flat_map(decode_vp).collect();
        let first_upsert = flattened
            .iter()
            .position(|m| !matches!(m, VectorResolvedMutation::Delete { .. }))
            .expect("upserts present");
        assert!(
            flattened[first_upsert..]
                .iter()
                .all(|m| !matches!(m, VectorResolvedMutation::Delete { .. })),
            "no delete follows an upsert across chunks"
        );
        let del_surrogates: Vec<u32> = flattened[..first_upsert]
            .iter()
            .map(|m| m.surrogate().as_u32())
            .collect();
        assert_eq!(del_surrogates, vec![103, 106, 109]);
    }
}
