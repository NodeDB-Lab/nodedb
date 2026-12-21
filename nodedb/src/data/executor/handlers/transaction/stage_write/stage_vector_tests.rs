use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::{DocumentOp, VectorWriteTargets};

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::control::server::shared::sql::staging_predicates::extract_affected_count;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::transaction::overlay::VectorMergeParams;
use crate::data::executor::handlers::vector_upsert::VectorDirectUpsertParams;
use crate::types::*;

const COLL: &str = "vp";
const FIELD: &str = "vec";

fn make_task(txn_id: Option<TxnId>) -> ExecutionTask {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        document_id: "r".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    });

    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan,
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

fn payload(owner: &str) -> Vec<u8> {
    let mut fields = HashMap::new();
    fields.insert("id".to_string(), Value::String("r".into()));
    fields.insert("owner".to_string(), Value::String(owner.into()));
    zerompk::to_msgpack_vec(&fields).expect("encode payload")
}

fn insert_op(intent: VectorDirectWriteIntent, surrogate: u32, vector: Vec<f32>) -> VectorOp {
    let collection = nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLL);
    match intent {
        VectorDirectWriteIntent::Insert => VectorOp::DirectInsert {
            collection,
            field: FIELD.into(),
            surrogate: Surrogate::new(surrogate),
            pk_bytes: b"r".to_vec(),
            vector,
            payload: payload("alice"),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        },
        VectorDirectWriteIntent::InsertIfAbsent => VectorOp::DirectInsertIfAbsent {
            collection,
            field: FIELD.into(),
            surrogate: Surrogate::new(surrogate),
            pk_bytes: b"r".to_vec(),
            vector,
            payload: payload("alice"),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
        },
        VectorDirectWriteIntent::Upsert => VectorOp::DirectUpsert {
            collection,
            field: FIELD.into(),
            surrogate: Surrogate::new(surrogate),
            pk_bytes: b"r".to_vec(),
            vector,
            payload: payload("bob"),
            quantization: nodedb_types::VectorQuantization::None,
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            on_conflict_updates: Vec::new(),
            rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
        },
    }
}

fn delete_op(surrogates: Vec<u32>) -> VectorOp {
    VectorOp::DirectDelete {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, COLL),
        field: FIELD.into(),
        targets: VectorWriteTargets::Surrogates(
            surrogates.into_iter().map(Surrogate::new).collect(),
        ),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::decided_earlier_in_request(),
    }
}

fn affected(resp: &Response) -> u64 {
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    extract_affected_count(resp.payload.as_bytes()).expect("count")
}

fn write_base(core: &mut CoreLoop, surrogate: u32, vector: &[f32]) {
    let task = make_task(None);
    let resp = core.execute_vector_direct_upsert(VectorDirectUpsertParams {
        task: &task,
        tid: 1,
        collection: COLL,
        field: FIELD,
        surrogate: Surrogate::new(surrogate),
        vector,
        payload: &payload("alice"),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: &[],
        intent: VectorDirectWriteIntent::Insert,
        on_conflict_updates: &[],
        rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
        returning: None,
        rls_filters: &[],
    });
    assert_eq!(resp.status, Status::Ok);
}

fn ranked(core: &CoreLoop, txn_id: TxnId, query: &[f32]) -> Vec<u32> {
    let mut hits = Vec::new();
    core.merge_vector_primary_overlay_into_search(
        VectorMergeParams {
            txn_id,
            database_id: DatabaseId::DEFAULT,
            tid: TenantId::new(1),
            collection: COLL,
            field_name: FIELD,
            query_vector: query,
            metric: nodedb_types::vector_distance::DistanceMetric::L2,
            top_k: 10,
            filter_bitmap: None,
            payload_filters: &[],
        },
        &mut hits,
    )
    .expect("merge");
    hits.iter()
        .filter_map(|h| h.id.storage_key().map(|k| k.surrogate().as_u32()))
        .collect()
}

#[test]
fn staged_insert_refuses_a_duplicate_and_if_absent_skips() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(7);
    let task = make_task(Some(txn_id));

    let first = core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::Insert, 3, vec![1.0, 0.0]),
    );
    assert_eq!(affected(&first), 1);

    let dup = core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::Insert, 3, vec![0.0, 1.0]),
    );
    assert_eq!(dup.status, Status::Error);
    assert!(matches!(
        dup.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
    ));

    let skip = core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::InsertIfAbsent, 3, vec![0.0, 1.0]),
    );
    assert_eq!(affected(&skip), 0);
    assert_eq!(ranked(&core, txn_id, &[1.0, 0.0]), vec![3]);
}

#[test]
fn staged_upsert_replaces_the_staged_vector() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(8);
    let task = make_task(Some(txn_id));
    core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::Insert, 3, vec![1.0, 0.0]),
    );
    let up = core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::Upsert, 3, vec![0.0, 1.0]),
    );
    assert_eq!(affected(&up), 1);
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(1), COLL.to_string());
    let Some(Staged::Put(body)) = core.staged_row(txn_id, &coll_key, 3).expect("read") else {
        panic!("the upsert must leave a staged put");
    };
    let row = StagedVectorRow::from_bytes(&body).expect("decode");
    assert_eq!(row.vector, vec![0.0, 1.0]);
    let fields = decode_payload_lowercased(&row.sidecar).expect("sidecar");
    assert_eq!(fields.get("owner"), Some(&Value::String("bob".into())));
}

#[test]
fn staged_delete_hides_a_base_row_and_a_redelete_counts_zero() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    write_base(&mut core, 5, &[1.0, 0.0]);
    let txn_id = TxnId::new(9);
    let task = make_task(Some(txn_id));

    // Surrogate 7 is bound but holds no row: it counts nothing. A repeated
    // target counts once.
    let del = core.execute_stage_vector(&task, 1, txn_id, &delete_op(vec![5, 5, 7]));
    assert_eq!(affected(&del), 1);
    let again = core.execute_stage_vector(&task, 1, txn_id, &delete_op(vec![5]));
    assert_eq!(affected(&again), 0);

    let dup = core.execute_stage_vector(
        &task,
        1,
        txn_id,
        &insert_op(VectorDirectWriteIntent::Insert, 5, vec![0.0, 1.0]),
    );
    assert_eq!(affected(&dup), 1, "a tombstoned key is free to re-insert");
    assert_eq!(ranked(&core, txn_id, &[0.0, 1.0]), vec![5]);
}

#[test]
fn staged_tombstone_removes_the_base_hit_from_a_search() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    write_base(&mut core, 5, &[1.0, 0.0]);
    let txn_id = TxnId::new(10);
    let task = make_task(Some(txn_id));
    core.execute_stage_vector(&task, 1, txn_id, &delete_op(vec![5]));

    let key = crate::data::executor::handlers::hybrid_key::HybridFusionKey::for_surrogate(
        Surrogate::new(5),
    );
    let mut hits = vec![crate::data::executor::response_codec::VectorSearchHit {
        id: key,
        distance: 0.0,
        doc_id: None,
        body: None,
    }];
    core.merge_vector_primary_overlay_into_search(
        VectorMergeParams {
            txn_id,
            database_id: DatabaseId::DEFAULT,
            tid: TenantId::new(1),
            collection: COLL,
            field_name: FIELD,
            query_vector: &[1.0, 0.0],
            metric: nodedb_types::vector_distance::DistanceMetric::L2,
            top_k: 10,
            filter_bitmap: None,
            payload_filters: &[],
        },
        &mut hits,
    )
    .expect("merge");
    assert!(hits.is_empty(), "the tombstoned base hit must be hidden");
}
