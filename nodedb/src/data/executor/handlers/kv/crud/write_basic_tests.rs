use crate::bridge::envelope::ErrorCode;
use std::collections::HashMap;

use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate, Value};

use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};

const TID: u64 = 1;
const COLL: &str = "kv_takeover";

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
fn put_and_insert_enforce_write_policy_on_new_and_replaced_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let did = DatabaseId::DEFAULT.as_u64();

    let alice_body = doc("alice", "secret");
    let bob_orig = doc("bob", "mine");
    let seed_alice = core.execute_kv_put(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_alice",
            value: &alice_body,
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(seed_alice.status, Status::Ok);

    let check = bob_check();
    let hijack_body = doc("bob", "hijacked");
    // Overwriting Alice's row with Bob's own body must refuse and leave Alice's row intact.
    let takeover = core.execute_kv_put(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_alice",
            value: &hijack_body,
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(takeover.status, Status::Error);
    assert!(matches!(
        takeover.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
    assert_eq!(
        read_key(&core, b"k_alice").as_deref(),
        Some(alice_body.as_slice())
    );

    // Fresh key with non-matching owner also fails on Insert.
    let bad_insert = core.execute_kv_insert(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_forged",
            value: &alice_body,
            ttl_ms: 0,
            surrogate: Surrogate::new(2),
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(bad_insert.status, Status::Error);
    assert!(matches!(
        bad_insert.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
    assert_eq!(read_key(&core, b"k_forged"), None);

    // Fresh key and own key overwrite both succeed under Bob's write policy.
    let own_put = core.execute_kv_put(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_bob",
            value: &bob_orig,
            ttl_ms: 0,
            surrogate: Surrogate::new(3),
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(own_put.status, Status::Ok, "{:?}", own_put.error_code);

    let own_overwrite = core.execute_kv_put(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_bob",
            value: &hijack_body,
            ttl_ms: 0,
            surrogate: Surrogate::new(3),
            rls_write_check: &check,
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(
        own_overwrite.status,
        Status::Ok,
        "{:?}",
        own_overwrite.error_code
    );
    assert_eq!(
        read_key(&core, b"k_bob").as_deref(),
        Some(hijack_body.as_slice())
    );

    // PendingInjection fails closed.
    let pending = core.execute_kv_put(
        &task,
        KvWriteParams {
            did,
            tid: TID,
            collection: COLL,
            key: b"k_pending",
            value: &bob_orig,
            ttl_ms: 0,
            surrogate: Surrogate::new(4),
            rls_write_check: &RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: &[],
        },
    );
    assert_eq!(pending.status, Status::Error);
    assert_eq!(read_key(&core, b"k_pending"), None);
}
