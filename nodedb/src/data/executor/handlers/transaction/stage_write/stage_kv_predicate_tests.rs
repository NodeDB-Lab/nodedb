use std::time::{Duration, Instant};

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::engine::kv::KvPutParams;
use crate::engine::kv::current_ms;
use crate::types::*;

fn make_task() -> ExecutionTask {
    let plan = PhysicalPlan::Document(DocumentOp::PointGet {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        document_id: "y".into(),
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
        txn_id: None,
        wal_lsn: None,
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

fn body(n: i64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "n": n })).unwrap()
}

fn filters_n_gt(n: i64) -> Vec<u8> {
    let f = vec![ScanFilter {
        field: "n".into(),
        op: nodedb_query::scan_filter::FilterOp::Gt,
        value: nodedb_types::Value::Integer(n),
        clauses: Vec::new(),
        expr: None,
    }];
    zerompk::to_msgpack_vec(&f).unwrap()
}

fn put_base(core: &mut CoreLoop, key: &[u8], n: i64, surrogate: u32) {
    core.kv_engine
        .put(KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: 1,
            collection: "c",
            key,
            value: &body(n),
            ttl_ms: 0,
            now_ms: current_ms(),
            surrogate: Surrogate::new(surrogate),
        })
        .expect("a bound row writes");
}

fn coll_key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(1), "c".to_string())
}

/// The count under `key` in a `{"<key>": n}` reply.
fn count_field(resp: &Response, key: &str) -> u64 {
    let v: serde_json::Value = nodedb_types::json_from_msgpack(resp.payload.as_bytes()).unwrap();
    v[key].as_u64().unwrap()
}

#[test]
fn predicate_delete_tombstones_base_matches_and_reports_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    put_base(&mut core, b"a", 1, 10);
    put_base(&mut core, b"b", 5, 11);
    let task = make_task();
    let txn_id = TxnId::new(1);

    let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(2),
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        limit: None,
    });
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(count_field(&resp, "deleted"), 1);
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    assert_eq!(
        overlay
            .get_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
            .unwrap()
            .as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(
        overlay.get(&coll_key(), 11).unwrap().as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(
        overlay
            .get_by_doc_id(&coll_key(), &kv_row_identity(b"a"))
            .unwrap()
            .as_deref(),
        None
    );
}

#[test]
fn predicate_update_sees_staged_put_and_hides_staged_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    put_base(&mut core, b"a", 5, 10);
    put_base(&mut core, b"b", 5, 11);
    let task = make_task();
    let txn_id = TxnId::new(1);
    // `a` is tombstoned this transaction; `z` is staged this transaction.
    core.txn_overlay_mut(txn_id)
        .insert_tombstone(coll_key(), 10, &kv_row_identity(b"a"))
        .unwrap();
    core.txn_overlay_mut(txn_id)
        .insert_put(coll_key(), 12, &kv_row_identity(b"z"), body(9))
        .unwrap();

    let updates = vec![(
        "n".to_string(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            nodedb_types::json_to_msgpack(&serde_json::json!(0)).unwrap(),
        ),
    )];
    let resp = core.stage_kv_predicate_update(StageKvPredicateUpdateParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(2),
        updates: &updates,
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        declared: &[],
    });
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        count_field(&resp, "affected"),
        2,
        "base `b` and staged `z` match; tombstoned `a` does not"
    );
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    for (key, surrogate) in [(&b"b"[..], 11u32), (&b"z"[..], 12u32)] {
        let staged = overlay.get(&coll_key(), surrogate).unwrap();
        let Some(Staged::Put(staged)) = staged.as_deref() else {
            panic!("{key:?} must be a staged put");
        };
        let v: serde_json::Value = nodedb_types::json_from_msgpack(staged).unwrap();
        assert_eq!(v["n"], serde_json::json!(0));
    }
    assert_eq!(
        overlay.get(&coll_key(), 10).unwrap().as_deref(),
        Some(&Staged::Tombstone)
    );
}

#[test]
fn predicate_dml_matching_nothing_reports_zero_and_stages_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    put_base(&mut core, b"a", 1, 10);
    let task = make_task();
    let txn_id = TxnId::new(1);

    let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(100),
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        limit: None,
    });
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(count_field(&resp, "deleted"), 0);
    assert!(core.txn_overlays.get(&txn_id).is_none_or(|o| o.is_empty()));
}

/// The newest system-time ordinal any version of `key` carries.
fn newest_ordinal(core: &CoreLoop, key: &[u8]) -> i64 {
    let (rows, _) = core.kv_engine.scan_at(crate::engine::kv::KvVersionedScan {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: 1,
        collection: "c",
        cursor: &[],
        count: usize::MAX,
        now_ms: current_ms(),
        match_pattern: None,
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::AllVersions,
    });
    rows.iter()
        .filter(|row| row.key == key)
        .map(|row| row.sys_from)
        .max()
        .expect("the key has a version")
}

/// Inside a block the predicate matches the rows visible at the block's
/// snapshot plus the block's own staged writes. A write committed after
/// the snapshot is not matched.
#[test]
fn predicate_dml_at_the_snapshot_ignores_a_later_commit_and_sees_staged_rows() {
    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    put_base(&mut core, b"a", 5, 10);
    put_base(&mut core, b"b", 1, 11);
    let snapshot = newest_ordinal(&core, b"a").max(newest_ordinal(&core, b"b"));
    // A concurrent commit after the snapshot moves `b` into the predicate.
    put_base(&mut core, b"b", 9, 11);
    assert!(newest_ordinal(&core, b"b") > snapshot);
    let task = make_task();
    let txn_id = TxnId::new(1);
    core.txn_overlay_mut(txn_id)
        .insert_put(coll_key(), 12, &kv_row_identity(b"z"), body(7))
        .unwrap();

    let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(2),
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: Some(snapshot),
        limit: None,
    });
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        count_field(&resp, "deleted"),
        2,
        "snapshot row `a` and staged `z` match; `b` changed after the snapshot"
    );
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    assert_eq!(
        overlay.get(&coll_key(), 10).unwrap().as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(
        overlay.get(&coll_key(), 12).unwrap().as_deref(),
        Some(&Staged::Tombstone)
    );
    assert_eq!(overlay.get(&coll_key(), 11).unwrap().as_deref(), None);

    // The same statement at the current state matches the later commit.
    let current_txn = TxnId::new(2);
    let resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
        task: &task,
        tid: 1,
        txn_id: current_txn,
        collection: "c",
        filter_bytes: &filters_n_gt(2),
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        limit: None,
    });
    assert_eq!(count_field(&resp, "deleted"), 2, "current `a` and `b`");
}

#[test]
fn predicate_update_preserves_and_delete_clears_prior_staged_ttls_and_respects_rollback() {
    use crate::data::executor::handlers::transaction::overlay::StagedTtl;
    use nodedb_physical::physical_plan::{KvOp, UpdateValue};
    use nodedb_types::QualifiedCollection;

    let dir = tempfile::tempdir().unwrap();
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.epoch_system_ms = Some(1_000_000);
    put_base(&mut core, b"a", 10, 10);
    put_base(&mut core, b"b", 20, 11);
    let task = make_task();
    let txn_id = TxnId::new(41);
    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "c");

    for k in [b"a".as_slice(), b"b"] {
        let exp = KvOp::Expire {
            collection: coll.clone(),
            key: k.to_vec(),
            ttl_ms: 50_000,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        };
        assert_eq!(
            core.execute_stage_kv(&task, 1, txn_id, &exp).status,
            Status::Ok
        );
    }
    let sp = core.txn_overlays.get(&txn_id).unwrap().journal_len();

    let updates = vec![(
        "n".to_string(),
        UpdateValue::Literal(nodedb_types::json_to_msgpack(&serde_json::json!(15)).unwrap()),
    )];
    let upd_resp = core.stage_kv_predicate_update(StageKvPredicateUpdateParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(15),
        updates: &updates,
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        declared: &[],
    });
    assert_eq!(upd_resp.status, Status::Ok);
    assert_eq!(count_field(&upd_resp, "affected"), 1);
    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .unwrap()
            .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(1_050_000)),
        "predicate update must preserve prior staged ExpireAt on matched row"
    );

    let del_resp = core.stage_kv_predicate_delete(StageKvPredicateDeleteParams {
        task: &task,
        tid: 1,
        txn_id,
        collection: "c",
        filter_bytes: &filters_n_gt(12),
        rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
        system_as_of: None,
        limit: None,
    });
    assert_eq!(del_resp.status, Status::Ok);
    assert_eq!(count_field(&del_resp, "deleted"), 1);

    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
            .unwrap(),
        Some(StagedTtl::Persist)
    );
    // `a` did not match `n > 15` and remains `ExpireAt`.
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"a"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(1_050_000))
    );

    // Savepoint rollback restores `b`'s ExpireAt.
    core.txn_overlay_mut(txn_id).rollback_to(sp).unwrap();
    assert_eq!(
        core.txn_overlays
            .get(&txn_id)
            .unwrap()
            .get_ttl_by_doc_id(&coll_key(), &kv_row_identity(b"b"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(1_050_000))
    );
}
