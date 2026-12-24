use crate::bridge::envelope::Response;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use std::sync::Arc;

use nodedb_physical::physical_plan::{KvOp, KvResolveOutcome, KvResolvedMutation};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use crate::bridge::envelope::{ErrorCode, PhysicalPlan, Status};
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
fn resolve(h: &CoreHarness, op: &KvOp) -> KvResolveOutcome {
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
fn apply(h: &mut CoreHarness, outcome: &KvResolveOutcome) -> Response {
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
fn drifted_precondition_retries_and_mutates_nothing() {
    let mut h = make_core();
    seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(5));

    let outcome = resolve(&h, &incr_op(b"counter", 3));

    // A concurrent write lands between the resolve and the apply.
    seed(&mut h.core, COLLECTION, b"counter", &i64_bytes(99));

    let resp = apply(&mut h, &outcome);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "a drifted precondition must yield OllpRetryRequired"
    );
    assert_eq!(
        stored(&h.core, COLLECTION, b"counter"),
        Some(i64_bytes(99)),
        "a refused apply must not mutate anything"
    );
}

#[test]
fn drift_scan_refuses_before_the_first_mutation_applies() {
    let mut h = make_core();
    seed(&mut h.core, COLLECTION, b"a", &i64_bytes(1));
    seed(&mut h.core, COLLECTION, b"b", &i64_bytes(2));

    // Hand-built two-mutation write whose SECOND precondition is stale: the
    // first must not land either.
    let outcome = KvResolveOutcome {
        mutations: vec![
            KvResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"a".to_vec(),
                value: i64_bytes(10),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(1),
                precondition: Some(i64_bytes(1)),
                expected_expire_at_ms: None,
            },
            KvResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
                key: b"b".to_vec(),
                value: i64_bytes(20),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(2),
                precondition: Some(i64_bytes(777)),
                expected_expire_at_ms: None,
            },
        ],
        response_payload: Vec::new(),
    };

    let resp = apply(&mut h, &outcome);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert_eq!(stored(&h.core, COLLECTION, b"a"), Some(i64_bytes(1)));
    assert_eq!(stored(&h.core, COLLECTION, b"b"), Some(i64_bytes(2)));
}

#[test]
fn absent_key_precondition_requires_the_key_to_stay_absent() {
    let mut h = make_core();

    let outcome = KvResolveOutcome {
        mutations: vec![KvResolvedMutation::Put {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"fresh".to_vec(),
            value: i64_bytes(1),
            ttl_ms: 0,
            expire_at_ms: 0,
            surrogate: Surrogate::new(1),
            precondition: None,
            expected_expire_at_ms: None,
        }],
        response_payload: Vec::new(),
    };

    // Someone created the key first: absent-means-absent, so this drifts.
    seed(&mut h.core, COLLECTION, b"fresh", &i64_bytes(42));
    let resp = apply(&mut h, &outcome);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert_eq!(stored(&h.core, COLLECTION, b"fresh"), Some(i64_bytes(42)));
}

#[test]
fn persist_on_an_absent_key_reports_not_found_at_apply() {
    let mut h = make_core();
    let outcome = KvResolveOutcome {
        mutations: vec![KvResolvedMutation::Persist {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"gone".to_vec(),
            precondition: None,
        }],
        response_payload: Vec::new(),
    };
    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.error_code.as_deref(), Some(&ErrorCode::NotFound));
}

fn reap(key: &[u8], expire_at_ms: u64) -> KvResolveOutcome {
    KvResolveOutcome {
        mutations: vec![KvResolvedMutation::Reap {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: key.to_vec(),
            expire_at_ms,
        }],
        response_payload: Vec::new(),
    }
}

/// Put `key` at ordinal 100, expiring at `expire_at_ms`.
fn put_expiring(core: &mut CoreLoop, key: &[u8], expire_at_ms: u64) {
    let scope = core.kv_engine.open_write_scope(Some(100));
    core.kv_engine
        .put_with_absolute_expiry(
            crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection: COLLECTION,
                key,
                value: b"v",
                ttl_ms: 1,
                now_ms: 1,
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            },
            expire_at_ms,
        )
        .expect("a bound row writes");
    core.kv_engine.close_write_scope(scope);
}

/// A reap ends the entry whose expiry it names, at that expiry's last
/// ordinal, whatever clock the apply reads.
#[test]
fn a_reap_ends_the_entry_it_names_at_its_expiry_instant() {
    let mut h = make_core();
    put_expiring(&mut h.core, b"s", 1_500);
    let resp = apply(&mut h, &reap(b"s", 1_500));
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let versions = h.core.kv_engine.get_at(
        did(),
        TID,
        COLLECTION,
        b"s",
        nodedb_types::SystemTimeScope::AsOf(1_499),
        u64::MAX,
    );
    assert!(
        versions.is_some(),
        "a cut before the expiry reads the value"
    );
    assert!(stored(&h.core, COLLECTION, b"s").is_none());
}

/// A reap of an expiry the key no longer holds is a no-op, never an
/// error: a write replaced the TTL before the reap applied.
#[test]
fn a_reap_of_a_replaced_expiry_changes_nothing() {
    let mut h = make_core();
    put_expiring(&mut h.core, b"s", u64::MAX - 1);
    let resp = apply(&mut h, &reap(b"s", 1_500));
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(stored(&h.core, COLLECTION, b"s"), Some(b"v".to_vec()));
}

/// The drift check judges expiry at the instant the entry carries, not
/// at the replica's clock: a replica whose clock passed the expiry still
/// sees the value the proposer saw, and reaches the proposer's verdict.
#[test]
fn the_drift_check_judges_expiry_at_the_carried_instant() {
    let mut h = make_core();
    put_expiring(&mut h.core, b"s", 5_000);
    let outcome = KvResolveOutcome {
        mutations: vec![KvResolvedMutation::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: b"s".to_vec(),
            precondition: Some(b"v".to_vec()),
            expected_expire_at_ms: None,
        }],
        response_payload: Vec::new(),
    };
    let mut t = task();
    t.resolved_now_ms = Some(4_000);
    let resp = h.core.execute_kv_resolved_write(
        &t,
        did(),
        TID,
        &outcome.mutations,
        &outcome.response_payload,
        &RlsWriteCheck::decided_earlier_in_request(),
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

/// A write that keeps the row's expiry carries the instant its resolve read, so
/// a `PERSIST` that lands before the apply refuses it. Wrong value: the apply
/// succeeds and installs the old expiry again. Mutation that turns it red: drop
/// `expecting_expiry` from any one of the four resolvers.
#[test]
fn a_persist_between_resolve_and_apply_refuses_every_expiry_preserving_write() {
    use nodedb_physical::physical_plan::{KvBatchIntent, KvDeclaredColumns, UpdateValue};

    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "n": 1 })).expect("encode row");
    let collection = || QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION);
    let updates = || {
        vec![(
            "n".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&nodedb_types::Value::Integer(2))
                    .expect("encode literal"),
            ),
        )]
    };
    let ops = [
        KvOp::FieldSet {
            collection: collection(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k".to_vec(),
            updates: updates(),
            surrogate: Surrogate::new(1),
            if_present: true,
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: Vec::new(),
        },
        KvOp::InsertOnConflictUpdate {
            collection: collection(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k".to_vec(),
            value: body.clone(),
            ttl_ms: 0,
            zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
            updates: updates(),
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: Vec::new(),
        },
        KvOp::BatchPut {
            collection: collection(),
            declared_columns: KvDeclaredColumns::none(),
            entries: vec![(b"k".to_vec(), body.clone())],
            entry_ttls_ms: Vec::new(),
            intent: KvBatchIntent::UpsertPreserve {
                zero_ttls: Vec::new(),
            },
            surrogates: vec![Surrogate::new(1)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        },
        KvOp::PredicateUpdate {
            collection: collection(),
            declared_columns: KvDeclaredColumns::none(),
            filters: Vec::new(),
            updates: updates(),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    ];

    for op in &ops {
        let mut h = make_core();
        h.core
            .kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: did(),
                tenant_id: TID,
                collection: COLLECTION,
                key: b"k",
                value: &body,
                ttl_ms: 600_000,
                now_ms: crate::engine::kv::current_ms(),
                surrogate: crate::engine::kv::test_support::row_surrogate(b"k"),
            })
            .expect("a bound row writes");
        let outcome = resolve(&h, op);

        // The same body with no TTL: only the expiry changes.
        seed(&mut h.core, COLLECTION, b"k", &body);

        let resp = apply(&mut h, &outcome);
        assert_eq!(
            resp.error_code.as_deref(),
            Some(&ErrorCode::OllpRetryRequired),
            "{op:?}"
        );
        assert_eq!(
            h.core
                .kv_engine
                .stored_expiry_ms(did(), TID, COLLECTION, b"k"),
            0,
            "the persisted row stays permanent: {op:?}"
        );
    }
}
