use std::collections::HashMap;
use std::time::{Duration, Instant};

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::{
    VectorDirectWriteIntent, VectorOp, VectorResolveOutcome, VectorResolvedMutation,
    VectorWriteTargets,
};
use nodedb_types::{RlsWriteCheck, Surrogate, Value};

use crate::bridge::envelope::{
    Admission, ErrorCode, ExemptReason, PhysicalPlan, Priority, Request, Response, Status,
};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
#[cfg(feature = "failpoints")]
use crate::control::server::dispatch_utils::write_definitely_not_applied;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TenantId, TraceId, VShardId};

use super::{VectorResolvedApplyParams, VectorResolvedIndexSpec};

const TID: u64 = 1;
const COLLECTION: &str = "vp_resolved";
const FIELD: &str = "emb";

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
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

fn task() -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(TID),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Vector(VectorOp::Search {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            query_vector: Vec::new(),
            top_k: Some(0),
            ef_search: 0,
            metric: Some(nodedb_types::vector_distance::DistanceMetric::L2),
            filter_bitmap: None,
            field_name: String::new(),
            rls_filters: Vec::new(),
            filters: Vec::new(),
            inline_prefilter_plan: None,
            ann_options: Default::default(),
            skip_payload_fetch: false,
            payload_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: Some(Lsn::new(7)),
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

fn payload(owner: &str) -> Vec<u8> {
    let mut map: HashMap<String, Value> = HashMap::new();
    map.insert("owner".into(), Value::String(owner.into()));
    zerompk::to_msgpack_vec(&map).expect("encode payload")
}

/// `owner = <owner>` as the injected write predicate.
fn owner_policy(owner: &str) -> RlsWriteCheck {
    let filter = ScanFilter {
        field: "owner".into(),
        op: FilterOp::Eq,
        value: Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    RlsWriteCheck::from_injected(zerompk::to_msgpack_vec(&vec![filter]).expect("encode"))
}

fn seed(h: &mut CoreHarness, surrogate: Surrogate, vector: &[f32], owner: &str) {
    let t = task();
    let resp = h
        .core
        .execute_vector_direct_upsert(VectorDirectUpsertParams {
            task: &t,
            tid: TID,
            collection: COLLECTION,
            field: FIELD,
            surrogate,
            vector,
            payload: &payload(owner),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: &[],
            intent: VectorDirectWriteIntent::Insert,
            on_conflict_updates: &[],
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        });
    assert_eq!(
        resp.status,
        Status::Ok,
        "seed {surrogate:?}: {:?}",
        resp.error_code
    );
}

fn stored_owner(h: &CoreHarness, surrogate: Surrogate) -> Option<String> {
    let row = h
        .core
        .vector_sidecar_row(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, surrogate)
        .expect("read sidecar")?;
    match row.fields.get("owner") {
        Some(Value::String(s)) => Some(s.to_string()),
        _ => None,
    }
}

fn delete_everything(rls_write_check: RlsWriteCheck) -> VectorOp {
    VectorOp::DirectDelete {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        field: FIELD.into(),
        targets: VectorWriteTargets::Predicate(Vec::new()),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check,
    }
}

fn resolve(h: &CoreHarness, op: &VectorOp) -> Response {
    let t = task();
    h.core.execute_vector_resolve_direct_write(&t, TID, op)
}

fn decode(resp: &Response) -> VectorResolveOutcome {
    assert_eq!(
        resp.status,
        Status::Ok,
        "resolve failed: {:?}",
        resp.error_code
    );
    zerompk::from_msgpack(resp.payload.as_bytes()).expect("decode resolve outcome")
}

fn apply(h: &mut CoreHarness, outcome: &VectorResolveOutcome) -> Response {
    let t = task();
    h.core
        .execute_vector_resolved_direct_write(VectorResolvedApplyParams {
            task: &t,
            tid: TID,
            index: VectorResolvedIndexSpec {
                collection: COLLECTION,
                field: FIELD,
                quantization: nodedb_types::VectorQuantization::None,
                storage_dtype: nodedb_types::VectorStorageDtype::F32,
                payload_indexes: &[],
            },
            mutations: &outcome.mutations,
            response_payload: &outcome.response_payload,
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
        })
}

fn affected(resp: &Response) -> u64 {
    crate::control::server::shared::sql::staging_predicates::extract_affected_count(
        resp.payload.as_bytes(),
    )
    .expect("affected count")
}

#[test]
fn resolve_reads_only_and_apply_removes_the_resolved_rows() {
    let mut h = make_core();
    seed(&mut h, Surrogate::new(1), &[1.0, 0.0], "alice");
    seed(&mut h, Surrogate::new(2), &[0.0, 1.0], "alice");

    let outcome = decode(&resolve(&h, &delete_everything(owner_policy("alice"))));
    assert_eq!(outcome.mutations.len(), 2);
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice")
    );
    assert_eq!(
        stored_owner(&h, Surrogate::new(2)).as_deref(),
        Some("alice")
    );

    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(affected(&resp), 2, "the shipped reply is returned verbatim");
    assert_eq!(stored_owner(&h, Surrogate::new(1)), None);
    assert_eq!(stored_owner(&h, Surrogate::new(2)), None);
}

#[test]
fn a_row_outside_the_policy_refuses_the_whole_resolve() {
    let mut h = make_core();
    seed(&mut h, Surrogate::new(1), &[1.0, 0.0], "alice");
    seed(&mut h, Surrogate::new(2), &[0.0, 1.0], "bob");

    let resp = resolve(&h, &delete_everything(owner_policy("alice")));
    assert_eq!(resp.status, Status::Error);
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice")
    );
    assert_eq!(stored_owner(&h, Surrogate::new(2)).as_deref(), Some("bob"));
}

#[test]
fn drifted_pre_image_retries_and_mutates_nothing() {
    let mut h = make_core();
    seed(&mut h, Surrogate::new(1), &[1.0, 0.0], "alice");
    seed(&mut h, Surrogate::new(2), &[0.0, 1.0], "alice");

    let outcome = decode(&resolve(&h, &delete_everything(owner_policy("alice"))));

    // A concurrent write lands on the SECOND row between resolve and apply.
    let t = task();
    let resp = h
        .core
        .execute_vector_direct_upsert(VectorDirectUpsertParams {
            task: &t,
            tid: TID,
            collection: COLLECTION,
            field: FIELD,
            surrogate: Surrogate::new(2),
            vector: &[0.5, 0.5],
            payload: &payload("carol"),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: &[],
            intent: VectorDirectWriteIntent::Upsert,
            on_conflict_updates: &[],
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            returning: None,
            rls_filters: &[],
        });
    assert_eq!(resp.status, Status::Ok);

    let resp = apply(&mut h, &outcome);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired),
        "a drifted pre-image must yield OllpRetryRequired"
    );
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice"),
        "the first row must survive: nothing applies when any row drifted"
    );
    assert_eq!(
        stored_owner(&h, Surrogate::new(2)).as_deref(),
        Some("carol")
    );
}

#[test]
fn an_upsert_resolved_against_an_absent_row_requires_it_to_stay_absent() {
    let mut h = make_core();
    seed(&mut h, Surrogate::new(1), &[1.0, 0.0], "alice");

    let outcome = VectorResolveOutcome {
        mutations: vec![VectorResolvedMutation::Upsert {
            surrogate: Surrogate::new(9),
            pk_bytes: b"r9".to_vec(),
            vector: vec![0.0, 1.0],
            payload: payload("alice"),
            old_payload: None,
        }],
        response_payload: Vec::new(),
    };
    seed(&mut h, Surrogate::new(9), &[0.0, 1.0], "bob");

    let resp = apply(&mut h, &outcome);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert_eq!(stored_owner(&h, Surrogate::new(9)).as_deref(), Some("bob"));
}

#[test]
fn a_resolved_update_rewrites_the_sidecar_and_keeps_the_node() {
    let mut h = make_core();
    seed(&mut h, Surrogate::new(1), &[1.0, 0.0], "alice");
    let index_key =
        CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, FIELD);
    let node_before = h
        .core
        .vector_direct_node(&index_key, Surrogate::new(1))
        .expect("bound");

    let op = VectorOp::DirectUpdate {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        field: FIELD.into(),
        targets: VectorWriteTargets::Surrogates(vec![Surrogate::new(1)]),
        new_vector: None,
        payload_patch: vec![(
            "owner".into(),
            nodedb_physical::physical_plan::UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::String("alice2".into()))
                    .expect("encode literal"),
            ),
        )],
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: owner_policy("alice2"),
    };
    let outcome = decode(&resolve(&h, &op));
    assert_eq!(outcome.mutations.len(), 1);
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice"),
        "resolve is read-only"
    );

    let resp = apply(&mut h, &outcome);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    assert_eq!(affected(&resp), 1);
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice2")
    );
    assert_eq!(
        h.core.vector_direct_node(&index_key, Surrogate::new(1)),
        Some(node_before),
        "a payload-only update keeps the HNSW node"
    );
}

/// Two upserts into an absent index carry different widths. The refusal
/// code claims nothing applied, so the first upsert does not land either.
#[test]
fn a_width_mismatch_late_in_the_write_applies_no_mutation() {
    let mut h = make_core();
    let mutations = vec![
        VectorResolvedMutation::Upsert {
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            vector: vec![1.0, 0.0],
            payload: payload("alice"),
            old_payload: None,
        },
        VectorResolvedMutation::Upsert {
            surrogate: Surrogate::new(2),
            pk_bytes: Vec::new(),
            vector: vec![1.0, 0.0, 0.0],
            payload: payload("alice"),
            old_payload: None,
        },
    ];
    let outcome = VectorResolveOutcome {
        mutations,
        response_payload: Vec::new(),
    };

    let resp = apply(&mut h, &outcome);

    assert_eq!(resp.status, Status::Error);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::DataException { .. })
        ),
        "got {:?}",
        resp.error_code
    );
    assert_eq!(stored_owner(&h, Surrogate::new(1)), None);
}

/// A resolved write whose later mutation fails leaves the earlier rows as they
/// were: the client is told that the write failed.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_later_mutation_puts_the_earlier_rows_back() {
    let mut h = make_core();
    let rows = [Surrogate::new(1), Surrogate::new(2)];
    seed(&mut h, rows[0], &[1.0, 0.0], "alice");
    seed(&mut h, rows[1], &[0.0, 1.0], "alice");
    let op = delete_everything(RlsWriteCheck::decided_earlier_in_request());
    let outcome = decode(&resolve(&h, &op));
    assert_eq!(outcome.mutations.len(), 2);

    {
        let _fail = nodedb_types::fail_point::FailGuard::fail(
            "vector_direct::resolved_later_row",
            "disk full",
        );
        let refused = apply(&mut h, &outcome);
        assert_ne!(refused.status, Status::Ok);
        assert!(
            refused
                .error_code
                .as_deref()
                .is_some_and(write_definitely_not_applied),
            "a write that was put back cancels its records: {:?}",
            refused.error_code
        );
    }
    for row in rows {
        assert_eq!(stored_owner(&h, row).as_deref(), Some("alice"));
    }

    assert_eq!(apply(&mut h, &outcome).status, Status::Ok);
    for row in rows {
        assert_eq!(stored_owner(&h, row), None);
    }
}

/// The first row of a new collection creates the index. When that row fails,
/// the index goes with it.
#[cfg(feature = "failpoints")]
#[test]
fn a_failed_first_row_leaves_no_index_behind() {
    let mut h = make_core();
    let outcome = VectorResolveOutcome {
        mutations: vec![VectorResolvedMutation::Upsert {
            surrogate: Surrogate::new(1),
            pk_bytes: Vec::new(),
            vector: vec![1.0, 0.0],
            payload: payload("alice"),
            old_payload: None,
        }],
        response_payload: Vec::new(),
    };
    let index_key =
        CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), TID, COLLECTION, FIELD);

    {
        let _fail =
            nodedb_types::fail_point::FailGuard::fail("vector_direct::row_write", "disk full");
        assert_ne!(apply(&mut h, &outcome).status, Status::Ok);
    }
    assert!(!h.core.vector_collections.contains_key(&index_key));
    assert!(!h.core.vector_params.contains_key(&index_key));

    assert_eq!(apply(&mut h, &outcome).status, Status::Ok);
    assert_eq!(
        stored_owner(&h, Surrogate::new(1)).as_deref(),
        Some("alice")
    );
}
