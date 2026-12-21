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
