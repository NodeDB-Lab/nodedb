use crate::data::executor::core_loop::CoreLoop;
use std::sync::Arc;

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, VShardId};

const TID: u64 = 1;
const COLLECTION: &str = "kv_resolved";

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

fn did() -> u64 {
    DatabaseId::DEFAULT.as_u64()
}

fn task() -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(TID),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"seed".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        None,
    )
}

fn seed(core: &mut CoreLoop, collection: &str, key: &[u8], value: &[u8]) {
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did(),
            tenant_id: TID,
            collection,
            key,
            value,
            ttl_ms: 0,
            now_ms: crate::engine::kv::current_ms(),
            surrogate: crate::engine::kv::test_support::row_surrogate(key),
        })
        .expect("a bound row writes");
}

fn stored(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<Vec<u8>> {
    core.kv_engine
        .get(did(), TID, collection, key, crate::engine::kv::current_ms())
}

/// A raw counter body: the decimal text of `v`.
fn i64_bytes(v: i64) -> Vec<u8> {
    v.to_string().into_bytes()
}

/// Run the resolve handler and decode its outcome.
fn resolve(h: &CoreHarness, op: &KvOp) -> nodedb_physical::physical_plan::KvResolveOutcome {
    let t = task();
    let resp = h.core.execute_kv_resolve_write(&t, did(), TID, op);
    assert_eq!(
        resp.status,
        Status::Ok,
        "resolve failed: {:?}",
        resp.error_code
    );
    zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode resolve outcome")
}

/// Apply an already-resolved outcome, as a replica does.
fn apply(
    h: &mut CoreHarness,
    outcome: &nodedb_physical::physical_plan::KvResolveOutcome,
) -> crate::bridge::envelope::Response {
    let t = task();
    h.core.execute_kv_resolved_write(
        &t,
        did(),
        TID,
        &outcome.mutations,
        &outcome.response_payload,
        &RlsWriteCheck::decided_earlier_in_request(),
    )
}

fn incr_op(key: &[u8], delta: i64) -> KvOp {
    KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        key: key.to_vec(),
        delta,
        ttl_ms: 0,
        ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    }
}

#[test]
fn incr_resolves_to_the_computed_post_image_and_applies_it() {
    let mut h = make_core();
    seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(5));

    let outcome = resolve(&h, &incr_op(b"counter", 3));
    assert_eq!(outcome.mutations.len(), 1);
    match &outcome.mutations[0] {
        nodedb_physical::physical_plan::KvResolvedMutation::Put {
            collection,
            key,
            value,
            precondition,
            ..
        } => {
            assert_eq!(collection.as_str(), COLLECTION);
            assert_eq!(key.as_slice(), b"counter");
            assert_eq!(value, &i64_bytes(8), "post-image must be 5 + 3");
            assert_eq!(
                precondition.as_deref(),
                Some(i64_bytes(5).as_slice()),
                "precondition must pin the exact image the resolve read"
            );
        }
        other => panic!("expected a Put mutation, got {other:?}"),
    }

    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, COLLECTION, b"counter"), Some(i64_bytes(8)));
    assert_eq!(
        resp.payload.as_bytes(),
        outcome.response_payload.as_slice(),
        "the apply must hand back the resolved payload verbatim"
    );
}

#[test]
fn cas_mismatch_resolves_to_zero_mutations_and_still_replies() {
    let mut h = make_core();
    let stored_value = zerompk::to_msgpack_vec(&"actual").expect("encode");
    seed(&mut h.core, COLLECTION, b"slot", &stored_value);

    let op = KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        key: b"slot".to_vec(),
        expected: b"not-the-stored-value".to_vec(),
        new_value: b"next".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    };
    let outcome = resolve(&h, &op);
    assert!(
        outcome.mutations.is_empty(),
        "a CAS that did not match writes nothing"
    );
    assert!(
        !outcome.response_payload.is_empty(),
        "it still owes the caller its failure reply"
    );

    let reported: serde_json::Value =
        nodedb_types::json_from_msgpack(&outcome.response_payload).expect("decode cas reply");
    assert_eq!(reported["success"], serde_json::json!(false));

    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, COLLECTION, b"slot"), Some(stored_value));
}

#[test]
fn cas_match_resolves_to_one_put() {
    let mut h = make_core();
    seed(&mut h.core, COLLECTION, b"slot", b"actual");

    let op = KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        key: b"slot".to_vec(),
        expected: b"actual".to_vec(),
        new_value: b"next".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    };
    let outcome = resolve(&h, &op);
    assert_eq!(outcome.mutations.len(), 1);

    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, COLLECTION, b"slot"), Some(b"next".to_vec()));
}

/// Store `5` under `key` with the absolute expiry `expire_at_ms`.
fn seed_counter(core: &mut CoreLoop, key: &[u8], expire_at_ms: u64) {
    core.kv_engine
        .put_with_absolute_expiry(
            crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection: COLLECTION,
                key,
                value: &i64_bytes(5),
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            },
            expire_at_ms,
        )
        .expect("a bound row writes");
}

fn expiry(core: &CoreLoop, key: &[u8]) -> u64 {
    core.kv_engine.stored_expiry_ms(did(), TID, COLLECTION, key)
}

/// Every atomic that keeps the row's expiry, each writing over `5` at `key`.
fn preserving_ops(key: &[u8]) -> [KvOp; 4] {
    let collection = || QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION);
    let columns = nodedb_physical::physical_plan::KvDeclaredColumns::none;
    let check = RlsWriteCheck::already_decided_elsewhere;
    let surrogate = crate::engine::kv::test_support::row_surrogate(key);
    [
        incr_op(key, 1),
        KvOp::IncrFloat {
            declared_columns: columns(),
            collection: collection(),
            key: key.to_vec(),
            delta: "1".into(),
            surrogate,
            rls_write_check: check(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        },
        KvOp::Cas {
            declared_columns: columns(),
            collection: collection(),
            key: key.to_vec(),
            expected: i64_bytes(5),
            new_value: i64_bytes(6),
            surrogate,
            rls_write_check: check(),
        },
        KvOp::GetSet {
            declared_columns: columns(),
            collection: collection(),
            key: key.to_vec(),
            new_value: i64_bytes(6),
            surrogate,
            rls_filters: Vec::new(),
            rls_write_check: check(),
        },
    ]
}

#[test]
fn an_expired_unreaped_row_lends_no_expiry_to_the_new_one() {
    let past = crate::engine::kv::current_ms() - 1_000;
    for mut op in preserving_ops(b"k") {
        // A CAS on an absent key creates it from an empty `expected`.
        if let KvOp::Cas { expected, .. } = &mut op {
            expected.clear();
        }
        let mut h = make_core();
        seed_counter(&mut h.core, b"k", past);

        let outcome = resolve(&h, &op);
        let resp = apply(&mut h, &outcome);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        assert!(
            stored(&h.core, COLLECTION, b"k").is_some(),
            "the write must be readable after {op:?}"
        );
        assert_eq!(expiry(&h.core, b"k"), 0, "{op:?}");
    }
}

#[test]
fn expire_or_persist_between_resolve_and_apply_is_drift() {
    let collection = || QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION);
    let ttl_changes = [
        KvOp::Expire {
            collection: collection(),
            key: b"k".to_vec(),
            ttl_ms: 7_200_000,
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        },
        KvOp::Persist {
            collection: collection(),
            key: b"k".to_vec(),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        },
    ];
    for op in preserving_ops(b"k") {
        for change in &ttl_changes {
            let mut h = make_core();
            let at = crate::engine::kv::current_ms() + 3_600_000;
            seed_counter(&mut h.core, b"k", at);
            let outcome = resolve(&h, &op);

            let changed = resolve(&h, change);
            assert_eq!(apply(&mut h, &changed).status, Status::Ok);
            let changed_at = expiry(&h.core, b"k");
            assert_ne!(changed_at, at, "{change:?}");

            let resp = apply(&mut h, &outcome);
            assert_eq!(
                resp.error_code.as_deref(),
                Some(&crate::bridge::envelope::ErrorCode::OllpRetryRequired),
                "{op:?} after {change:?}"
            );
            assert_eq!(expiry(&h.core, b"k"), changed_at);
            assert_eq!(stored(&h.core, COLLECTION, b"k"), Some(i64_bytes(5)));
        }
    }
}
