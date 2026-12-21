use std::collections::HashMap;

use nodedb_physical::physical_plan::{VectorDirectWriteIntent, VectorResolvedMutation};
use nodedb_types::{
    PayloadIndexKind, RlsWriteCheck, Surrogate, Value, VectorQuantization, VectorStorageDtype,
};
use nodedb_vector::collection::FilterPredicate;
use nodedb_wal::record::RecordType;

use crate::bridge::envelope::{ErrorCode, Status};
use crate::control::server::wal_dispatch::{
    VectorResolvedDirectWritePayload, encode_vector_resolved_direct_write_payload,
};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task, wal_task};
use crate::data::executor::handlers::transaction::redo_apply::CommittedRedo;
use crate::data::executor::handlers::transaction::redo_apply::test_commit::failing_install_sub_record;
use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;
use crate::wal::{RedoRecord, RedoSubRecord};

const TID: u64 = 1;
const VP: &str = "vp_resolved_rb";
const FIELD: &str = "emb";

fn sidecar(tag: &str) -> Vec<u8> {
    let map = HashMap::from([("tag".to_string(), Value::String(tag.into()))]);
    zerompk::to_msgpack_vec(&map).expect("encode sidecar")
}

fn payload_indexes() -> Vec<(String, PayloadIndexKind)> {
    vec![("tag".to_string(), PayloadIndexKind::Equality)]
}

fn seed_row(core: &mut CoreLoop, s: u32, tag: &str) {
    let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
        task: &make_default_task(),
        tid: TID,
        collection: VP,
        field: FIELD,
        surrogate: Surrogate::new(s),
        vector: &[s as f32, 0.5, 1.5, 2.5],
        payload: &sidecar(tag),
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: &payload_indexes(),
        intent: VectorDirectWriteIntent::Upsert,
        on_conflict_updates: &[],
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: &[],
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

fn resolved_sub(mutations: Vec<VectorResolvedMutation>) -> RedoSubRecord {
    let payload = encode_vector_resolved_direct_write_payload(VectorResolvedDirectWritePayload {
        collection: VP,
        field: FIELD,
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        payload_indexes: &payload_indexes(),
        mutations: &mutations,
    })
    .expect("encode resolved write");
    RedoSubRecord {
        record_type: RecordType::VectorResolvedDirectWrite as u32,
        payload,
    }
}

fn upsert(s: u32, tag: &str, old: Option<Vec<u8>>) -> VectorResolvedMutation {
    VectorResolvedMutation::Upsert {
        surrogate: Surrogate::new(s),
        pk_bytes: format!("k{s}").into_bytes(),
        vector: vec![s as f32, 1.0, 2.0, 3.0],
        payload: sidecar(tag),
        old_payload: old,
    }
}

fn delete(s: u32, old: Vec<u8>) -> VectorResolvedMutation {
    VectorResolvedMutation::Delete {
        surrogate: Surrogate::new(s),
        old_payload: old,
    }
}

type VectorSnapshotRow = (u32, Option<Vec<f32>>, Option<Vec<u8>>);

fn snapshot(core: &CoreLoop, max_s: u32) -> Vec<VectorSnapshotRow> {
    let idx = CoreLoop::vector_index_key(0, TID, VP, FIELD);
    let coll = core.vector_collections.get(&idx);
    (101..=max_s)
        .map(|s| {
            let sur = Surrogate::new(s);
            let vec = coll.and_then(|c| c.vector_for_surrogate(sur));
            let sc = core.vector_sidecar_bytes(0, TID, VP, sur).expect("sidecar");
            (s, vec, sc)
        })
        .collect()
}

fn bitmap_surrogates(core: &CoreLoop, tag: &str) -> Vec<u32> {
    let idx = CoreLoop::vector_index_key(0, TID, VP, FIELD);
    let coll = core.vector_collections.get(&idx).expect("index");
    let bm = coll
        .payload
        .pre_filter(&FilterPredicate::Eq {
            field: "tag".into(),
            value: Value::String(tag.into()),
        })
        .expect("indexed field");
    let mut out: Vec<u32> = bm
        .iter()
        .filter_map(|id| coll.get_surrogate(id))
        .map(|s| s.as_u32())
        .collect();
    out.sort_unstable();
    out
}

fn apply_and_expect_rolled_back(core: &mut CoreLoop, lsn: u64, ops: Vec<RedoSubRecord>) {
    let redo = RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
    .to_bytes()
    .expect("encode redo");

    let resp = core.execute_apply_transaction_redo(
        &wal_task(lsn),
        TID,
        CommittedRedo {
            redo: &redo,
            collections: &[VP.to_string(), "refusal_probe".to_string()],
            sum_targets: &[],
            pins: &Default::default(),
        },
    );
    assert_eq!(resp.status, Status::Error);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RetryableRefusal { .. })
        ),
        "unexpected error: {:?}",
        resp.error_code
    );
    assert!(!core.fail_stop.is_stopped());
}

#[test]
fn multiple_resolved_direct_writes_roll_back_cleanly() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    for s in 101..=105u32 {
        seed_row(&mut core, s, &format!("base_{s}"));
    }
    let before = snapshot(&core, 107);

    apply_and_expect_rolled_back(
        &mut core,
        50,
        vec![
            resolved_sub(vec![
                delete(101, sidecar("base_101")),
                delete(102, sidecar("base_102")),
                delete(103, sidecar("base_103")),
            ]),
            resolved_sub(vec![
                delete(104, sidecar("base_104")),
                upsert(105, "mid_105", Some(sidecar("base_105"))),
            ]),
            resolved_sub(vec![
                upsert(106, "new_106", None),
                upsert(107, "new_107", None),
            ]),
            resolved_sub(vec![
                upsert(105, "final_105", Some(sidecar("mid_105"))),
                delete(106, sidecar("new_106")),
            ]),
            failing_install_sub_record(),
        ],
    );
    assert_eq!(snapshot(&core, 107), before);
    for s in 101..=105u32 {
        assert_eq!(bitmap_surrogates(&core, &format!("base_{s}")), vec![s]);
    }
    assert!(bitmap_surrogates(&core, "final_105").is_empty());
    assert!(bitmap_surrogates(&core, "new_107").is_empty());
}

#[test]
fn duplicate_surrogates_in_single_resolved_direct_write_validate_once_and_roll_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_row(&mut core, 101, "base_101");
    let before = snapshot(&core, 101);

    apply_and_expect_rolled_back(
        &mut core,
        51,
        vec![
            resolved_sub(vec![
                delete(101, sidecar("base_101")),
                upsert(101, "rebound_101", None),
            ]),
            failing_install_sub_record(),
        ],
    );
    assert_eq!(snapshot(&core, 101), before);
    assert_eq!(bitmap_surrogates(&core, "base_101"), vec![101]);
    assert!(bitmap_surrogates(&core, "rebound_101").is_empty());
}
