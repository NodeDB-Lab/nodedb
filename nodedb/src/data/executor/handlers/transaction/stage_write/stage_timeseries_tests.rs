use std::collections::HashMap;

use nodedb_types::{DatabaseId, RlsWriteCheck, TenantId};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::overlay::Staged;

const TID: u64 = 1;

#[test]
fn msgpack_stage_aligns_preview_indices_across_empty_and_time_only_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let txn_id = TxnId::new(17);
    let mut req = make_default_task().request;
    req.txn_id = Some(txn_id);
    let task = ExecutionTask::new(req);

    // First batch establishes integer type for `val` in the preview schema chain.
    let seed_rows = Value::Array(vec![Value::Object(HashMap::from([
        ("ts".to_string(), Value::Integer(1_000)),
        ("val".to_string(), Value::Integer(1)),
    ]))]);
    let seed_payload = nodedb_types::value_to_msgpack(&seed_rows).expect("seed payload");
    let seed_resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
        task: &task,
        tid: TID,
        txn_id,
        collection: "metrics",
        payload: &seed_payload,
        surrogates: &[Surrogate::new(1)],
        format: "msgpack",
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
    });
    assert_eq!(seed_resp.status, Status::Ok, "{:?}", seed_resp.error_code);

    // Second batch contains:
    //   idx 0: empty map {} (skips ILP emission)
    //   idx 1: valid row (ILP line 0 -> accepted)
    //   idx 2: time-only + null field (skips ILP emission)
    //   idx 3: type-mismatch string for `val` (ILP line 1 -> rejected by preview)
    //   idx 4: valid row (ILP line 2 -> accepted)
    let batch_rows = Value::Array(vec![
        Value::Object(HashMap::new()),
        Value::Object(HashMap::from([
            ("ts".to_string(), Value::Integer(2_000)),
            ("val".to_string(), Value::Integer(10)),
        ])),
        Value::Object(HashMap::from([
            ("ts".to_string(), Value::Integer(2_500)),
            ("val".to_string(), Value::Null),
        ])),
        Value::Object(HashMap::from([
            ("ts".to_string(), Value::Integer(3_000)),
            ("val".to_string(), Value::String("bad".into())),
        ])),
        Value::Object(HashMap::from([
            ("ts".to_string(), Value::Integer(4_000)),
            ("val".to_string(), Value::Integer(20)),
        ])),
    ]);
    let batch_payload = nodedb_types::value_to_msgpack(&batch_rows).expect("batch payload");
    let surrogates = [
        Surrogate::new(10),
        Surrogate::new(11),
        Surrogate::new(12),
        Surrogate::new(13),
        Surrogate::new(14),
    ];
    let resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
        task: &task,
        tid: TID,
        txn_id,
        collection: "metrics",
        payload: &batch_payload,
        surrogates: &surrogates,
        format: "msgpack",
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let counts: serde_json::Value =
        nodedb_types::json_from_msgpack(resp.payload.as_bytes()).expect("counts");
    assert_eq!(counts["affected"], serde_json::json!(2));
    assert_eq!(counts["rejected"], serde_json::json!(1));

    let coll_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "metrics".to_string(),
    );
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    assert!(
        overlay.get(&coll_key, 10).unwrap().is_none(),
        "empty map skipped"
    );
    assert!(
        overlay.get(&coll_key, 12).unwrap().is_none(),
        "time-only/null skipped"
    );
    assert!(
        overlay.get(&coll_key, 13).unwrap().is_none(),
        "preview-rejected row skipped"
    );

    for (surrogate, expected_val) in [(11u32, 10i64), (14u32, 20i64)] {
        let Some(Staged::Put(bytes)) = overlay
            .get(&coll_key, surrogate)
            .unwrap()
            .as_deref()
            .cloned()
        else {
            panic!("surrogate {surrogate} must be staged");
        };
        let Value::Object(row) = nodedb_types::decode_object(&bytes).expect("row") else {
            panic!("a staged row is an object");
        };
        assert_eq!(
            row.get("val"),
            Some(&Value::Integer(expected_val)),
            "{row:?}"
        );
    }
}

#[test]
fn msgpack_stage_stamps_an_untimed_row_so_the_transaction_reads_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.epoch_system_ms = Some(1_700_000_000_123);
    let txn_id = TxnId::new(18);
    let mut req = make_default_task().request;
    req.txn_id = Some(txn_id);
    let task = ExecutionTask::new(req);

    let rows = Value::Array(vec![Value::Object(HashMap::from([(
        "val".to_string(),
        Value::Integer(7),
    )]))]);
    let payload = nodedb_types::value_to_msgpack(&rows).expect("payload");
    let resp = core.stage_timeseries_insert(StageTimeseriesInsertParams {
        task: &task,
        tid: TID,
        txn_id,
        collection: "metrics",
        payload: &payload,
        surrogates: &[Surrogate::new(20)],
        format: "msgpack",
        rls_write_check: &RlsWriteCheck::NoPolicyApplies,
    });
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let time_column = core.ts_time_column(DatabaseId::DEFAULT, TenantId::new(TID), "metrics");
    let coll_key = (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "metrics".to_string(),
    );
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    let Some(Staged::Put(bytes)) = overlay.get(&coll_key, 20).unwrap().as_deref().cloned() else {
        panic!("the untimed row must be staged");
    };
    let Value::Object(row) = nodedb_types::decode_object(&bytes).expect("row") else {
        panic!("a staged row is an object");
    };
    assert_eq!(row.get("val"), Some(&Value::Integer(7)));
    assert_eq!(
        row.get(&time_column),
        Some(&Value::Integer(1_700_000_000_123)),
        "{row:?}"
    );
}
