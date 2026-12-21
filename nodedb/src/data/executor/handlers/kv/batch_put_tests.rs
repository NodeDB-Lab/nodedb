use std::collections::HashMap;

use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate, Value};

use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

const TID: u64 = 1;
const COLL: &str = "kv_batch_takeover";

fn doc(owner: &str, note: &str) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("owner".to_string(), Value::String(owner.into())),
        ("note".to_string(), Value::String(note.into())),
    ])))
    .expect("encode kv doc")
}

fn bob_check() -> RlsWriteCheck {
    RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("predicate"),
    )
}

fn read_key(core: &CoreLoop, key: &[u8]) -> Option<Vec<u8>> {
    core.kv_engine.get(
        DatabaseId::DEFAULT.as_u64(),
        TID,
        COLL,
        key,
        crate::engine::kv::current_ms(),
    )
}

#[test]
fn batch_put_blocks_owner_takeover_atomically_and_allows_own_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let did = DatabaseId::DEFAULT.as_u64();

    let alice_body = doc("alice", "orig");
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: COLL,
            key: b"k_alice",
            value: &alice_body,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: Surrogate::new(1),
        })
        .expect("seed alice");

    let check = bob_check();
    let hijack = doc("bob", "hijacked");
    let new_mine = doc("bob", "new");
    // Batch containing Bob's fresh key plus an overwrite of Alice's key must refuse atomically.
    for intent in [KvBatchIntent::Put, KvBatchIntent::Upsert] {
        let resp = core.execute_kv_batch_put(
            &task,
            KvBatchPutArgs {
                did,
                tid: TID,
                collection: COLL,
                entries: &[
                    (b"k_bob_new".to_vec(), new_mine.clone()),
                    (b"k_alice".to_vec(), hijack.clone()),
                ],
                entry_ttls_ms: &[],
                intent: &intent,
                surrogates: &[Surrogate::new(2), Surrogate::new(1)],
                rls_write_check: &check,
                returning: None,
                rls_filters: &[],
                declared: &[],
            },
        );
        assert_eq!(resp.status, Status::Error);
        assert!(matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RejectedAuthz { .. })
        ));
        assert_eq!(
            read_key(&core, b"k_alice").as_deref(),
            Some(alice_body.as_slice())
        );
        assert_eq!(read_key(&core, b"k_bob_new"), None);
    }

    // Batch writing only Bob's fresh key + overwriting Bob's own key succeeds.
    let updated = doc("bob", "updated");
    let ok1 = core.execute_kv_batch_put(
        &task,
        KvBatchPutArgs {
            did,
            tid: TID,
            collection: COLL,
            entries: &[
                (b"k_bob_new".to_vec(), new_mine),
                (b"k_bob_new".to_vec(), updated.clone()),
            ],
            entry_ttls_ms: &[],
            intent: &KvBatchIntent::Upsert,
            surrogates: &[Surrogate::new(2), Surrogate::new(2)],
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
            declared: &[],
        },
    );
    assert_eq!(ok1.status, Status::Ok, "{:?}", ok1.error_code);
    assert_eq!(
        read_key(&core, b"k_bob_new").as_deref(),
        Some(updated.as_slice())
    );

    // PendingInjection fails closed even on an empty batch.
    let pending = core.execute_kv_batch_put(
        &task,
        KvBatchPutArgs {
            did,
            tid: TID,
            collection: COLL,
            entries: &[],
            entry_ttls_ms: &[],
            intent: &KvBatchIntent::Put,
            surrogates: &[],
            rls_write_check: &RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: &[],
            declared: &[],
        },
    );
    assert_eq!(pending.status, Status::Error);
}
