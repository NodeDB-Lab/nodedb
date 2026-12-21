use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_types::{DatabaseId, QualifiedCollection};

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::task::ExecutionTask;
use crate::types::TxnId;

const TID: u64 = 1;

fn unkeyed_ingest() -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: b"metrics,host=a value=1".to_vec(),
        format: "ilp".to_owned(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

/// Stage the unkeyed ingest at `stage_ms` and resolve it at
/// `resolve_ms`. Returns the resolved redo record.
fn stage_then_resolve(stage_ms: i64, resolve_ms: i64) -> Vec<u8> {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(5);
    let mut request = make_default_task().request;
    request.txn_id = Some(txn_id);
    let task = ExecutionTask::new(request);
    let plan = unkeyed_ingest();

    core.epoch_system_ms = Some(stage_ms);
    let staged = core.execute_stage_write(&task, TID, &plan);
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);

    core.epoch_system_ms = Some(resolve_ms);
    let resolved = core.execute_resolve_txn(&task, TID, txn_id, std::slice::from_ref(&plan));
    assert_eq!(resolved.status, Status::Ok, "{:?}", resolved.error_code);
    resolved.payload.as_bytes().to_vec()
}

/// A sequenced transaction stages its resolved ingest, then a later plan
/// of the same transaction scans the collection: the scan reads the
/// staged row, as a non-sequenced transaction reads its own rows.
#[test]
fn a_staged_resolved_ingest_reads_back_in_its_transaction() {
    use crate::data::executor::handlers::timeseries::TsResolveInput;
    use crate::data::executor::handlers::transaction::overlay::TimeseriesOverlayMergeParams;
    use crate::engine::timeseries::resolved_ingest::{RESOLVED_INGEST_FORMAT, TsDriftPolicy};
    use crate::types::TenantId;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "metrics");
    let txn_id = TxnId::new(9);
    let mut request = make_default_task().request;
    request.txn_id = Some(txn_id);
    let task = ExecutionTask::new(request);

    let batch = core
        .resolve_ts_batch(
            &task,
            TsResolveInput {
                tid: TenantId::new(TID),
                collection: collection.as_str(),
                lines: &["metrics,host=a value=2.5 1000000000".to_string()],
                now_ms: 1_000,
                drift: TsDriftPolicy::ApplyByName,
                needs_images: false,
                base: None,
            },
        )
        .expect("resolve");
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: collection.clone(),
        payload: batch.to_bytes().expect("encode batch"),
        format: RESOLVED_INGEST_FORMAT.to_owned(),
        wal_lsn: None,
        surrogates: vec![nodedb_types::Surrogate::new(41)],
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let staged = core.execute_stage_write(&task, TID, &plan);
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);

    let coll_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        collection.as_str().to_string(),
    );
    let mut rows = Vec::new();
    core.merge_overlay_into_timeseries_scan(
        TimeseriesOverlayMergeParams {
            txn_id,
            coll_key: &coll_key,
            time_range: (i64::MIN, i64::MAX),
            filter_predicates: &[],
            has_filters: false,
            rls_predicates: &[],
            limit: usize::MAX,
        },
        &mut rows,
    )
    .expect("merge the overlay");
    assert_eq!(rows.len(), 1, "the staged row reads back: {rows:?}");
    let rmpv::Value::Map(fields) = &rows[0] else {
        panic!("a staged row reads as a map: {:?}", rows[0]);
    };
    let value = fields
        .iter()
        .find(|(key, _)| key.as_str() == Some("value"))
        .map(|(_, value)| value.clone());
    assert_eq!(value, Some(rmpv::Value::F64(2.5)));
}

/// A staged statement reports the lines its stage-time preview rejects:
/// `affected` counts the lines the preview accepts, `rejected` the rest.
#[test]
fn a_staged_ingest_reports_the_lines_its_preview_rejects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let mut request = make_default_task().request;
    request.txn_id = Some(TxnId::new(6));
    let task = ExecutionTask::new(request);
    let plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: b"metrics value=1 1000000000\nmetrics value=\"text\" 2000000000".to_vec(),
        format: "ilp".to_owned(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    });

    let staged = core.execute_stage_write(&task, TID, &plan);
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);
    let json =
        crate::data::executor::response_codec::decode_payload_to_json(staged.payload.as_bytes());
    let body: serde_json::Value = sonic_rs::from_str(&json).expect("decode response");
    assert_eq!(body["affected"], serde_json::json!(1));
    assert_eq!(body["rejected"], serde_json::json!(1));
}

/// A staged statement previews against the schema the transaction's
/// earlier staged ingest into the collection previewed to, not the live
/// one: a field that conflicts with a column only the earlier statement
/// added is rejected at the statement, as COMMIT rejects it.
#[test]
fn a_staged_preview_chains_the_transactions_earlier_ingests() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let mut request = make_default_task().request;
    request.txn_id = Some(TxnId::new(8));
    let task = ExecutionTask::new(request);
    let ingest = |payload: &[u8]| {
        PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
            payload: payload.to_vec(),
            format: "ilp".to_owned(),
            wal_lsn: None,
            surrogates: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        })
    };
    let rejected = |core: &mut CoreLoop, payload: &[u8]| {
        let staged = core.execute_stage_write(&task, TID, &ingest(payload));
        assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);
        let json = crate::data::executor::response_codec::decode_payload_to_json(
            staged.payload.as_bytes(),
        );
        let body: serde_json::Value = sonic_rs::from_str(&json).expect("decode response");
        body["rejected"].clone()
    };

    assert_eq!(
        rejected(&mut core, b"metrics extra=1.5 1000000000"),
        serde_json::json!(0)
    );
    assert_eq!(
        rejected(&mut core, b"metrics extra=\"text\" 2000000000"),
        serde_json::json!(1),
        "the second statement previews against the column the first one added"
    );
}

/// Two rows among two comment lines and a blank line.
const COMMENTED: &[u8] = b"# first note\n\
    metrics,host=a value=1 1000000000\n\
    \n  # second note\n\
    metrics,host=b value=2 2000000000\n";

/// A raw line-protocol ingest of `payload` into `metrics`.
fn raw_ilp_ingest(payload: &[u8], surrogates: Vec<nodedb_types::Surrogate>) -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "metrics"),
        payload: payload.to_vec(),
        format: "ilp".to_owned(),
        wal_lsn: None,
        surrogates,
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

/// The `affected` and `rejected` counts a staged statement answers.
fn staged_counts(response: &crate::bridge::envelope::Response) -> serde_json::Value {
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let json =
        crate::data::executor::response_codec::decode_payload_to_json(response.payload.as_bytes());
    let body: serde_json::Value = sonic_rs::from_str(&json).expect("decode response");
    serde_json::json!({
        "affected": body["affected"].clone(),
        "rejected": body["rejected"].clone(),
    })
}

/// An unkeyed ingest with comment lines passes its row-count check. A
/// comment line is not a row, so it is neither affected nor rejected.
#[test]
fn an_unkeyed_ingest_with_comment_lines_counts_its_rows_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let mut request = make_default_task().request;
    request.txn_id = Some(TxnId::new(11));
    let task = ExecutionTask::new(request);

    let staged = core.execute_stage_write(&task, TID, &raw_ilp_ingest(COMMENTED, Vec::new()));
    assert_eq!(
        staged_counts(&staged),
        serde_json::json!({ "affected": 2, "rejected": 0 })
    );
}

/// A raw line-protocol ingest that carries surrogates stages one row per
/// surrogate, reads back in its transaction, and commits. A comment line
/// takes no surrogate.
#[test]
fn a_keyed_raw_ilp_ingest_stages_and_commits() {
    use crate::data::executor::handlers::transaction::overlay::TimeseriesOverlayMergeParams;
    use crate::types::TenantId;

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(12);
    let mut request = make_default_task().request;
    request.txn_id = Some(txn_id);
    let task = ExecutionTask::new(request);
    let plan = raw_ilp_ingest(
        COMMENTED,
        vec![
            nodedb_types::Surrogate::new(51),
            nodedb_types::Surrogate::new(52),
        ],
    );

    let staged = core.execute_stage_write(&task, TID, &plan);
    assert_eq!(
        staged_counts(&staged),
        serde_json::json!({ "affected": 2, "rejected": 0 })
    );

    let coll_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        QualifiedCollection::new(DatabaseId::DEFAULT, "metrics")
            .as_str()
            .to_string(),
    );
    let mut rows = Vec::new();
    core.merge_overlay_into_timeseries_scan(
        TimeseriesOverlayMergeParams {
            txn_id,
            coll_key: &coll_key,
            time_range: (i64::MIN, i64::MAX),
            filter_predicates: &[],
            has_filters: false,
            rls_predicates: &[],
            limit: usize::MAX,
        },
        &mut rows,
    )
    .expect("merge the overlay");
    assert_eq!(rows.len(), 2, "both staged rows read back: {rows:?}");

    let resolved = core.execute_resolve_txn(&task, TID, txn_id, std::slice::from_ref(&plan));
    assert_eq!(resolved.status, Status::Ok, "{:?}", resolved.error_code);
}

/// A raw line-protocol ingest whose surrogates do not match its rows is
/// refused before anything is staged.
#[test]
fn a_keyed_raw_ilp_ingest_needs_one_surrogate_per_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(13);
    let mut request = make_default_task().request;
    request.txn_id = Some(txn_id);
    let task = ExecutionTask::new(request);
    let surrogates = (51..55).map(nodedb_types::Surrogate::new).collect();

    let staged = core.execute_stage_write(&task, TID, &raw_ilp_ingest(COMMENTED, surrogates));
    assert_eq!(staged.status, Status::Error);
    assert!(
        core.txn_overlays
            .get(&txn_id)
            .is_none_or(|overlay| overlay.is_empty()),
        "a refused ingest stages no row"
    );
}

#[test]
fn an_unkeyed_ingest_resolves_with_the_instant_its_statement_read() {
    let staged_early = stage_then_resolve(1_000_000, 9_000_000);
    assert_eq!(
        staged_early,
        stage_then_resolve(1_000_000, 1_000_000),
        "the untimed row carries the stage instant"
    );
    assert_ne!(
        staged_early,
        stage_then_resolve(9_000_000, 9_000_000),
        "the commit instant does not reach the row"
    );
}
