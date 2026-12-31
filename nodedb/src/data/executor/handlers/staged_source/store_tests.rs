// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::Value;
use rust_decimal::Decimal;

use super::*;
use crate::bridge::envelope::{ErrorCode, Status};
use crate::data::executor::core_loop::tests::{make_core, make_default_task};
use crate::types::TxnId;

const TID: u64 = 1;

fn msgpack_row(pairs: Vec<(&str, Value)>) -> Vec<u8> {
    let map: HashMap<String, Value> = pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode source row")
}

#[test]
fn stage_source_page_partitions_deterministically_and_isolates_null_keys() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let task = make_default_task();
    let txn_id = TxnId::new(101);
    let stage_id = 7;

    let page0 = vec![
        msgpack_row(vec![("k", Value::Integer(10)), ("v", Value::Integer(1))]),
        msgpack_row(vec![("k", Value::Null), ("v", Value::Integer(2))]),
        msgpack_row(vec![
            ("k", Value::String("abc".into())),
            ("v", Value::Integer(3)),
        ]),
    ];
    let page1 = vec![
        msgpack_row(vec![("v", Value::Integer(4))]), // missing join col -> null_partition
        msgpack_row(vec![("k", Value::Integer(20)), ("v", Value::Integer(5))]),
    ];

    let r0 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "src",
            join_col: "k",
            page_index: 0,
            rows: &page0,
        },
    );
    assert_eq!(r0.status, Status::Ok, "{:?}", r0.error_code);

    let r1 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "src",
            join_col: "k",
            page_index: 1,
            rows: &page1,
        },
    );
    assert_eq!(r1.status, Status::Ok, "{:?}", r1.error_code);

    assert!(
        !core.txn_overlays.contains_key(&txn_id),
        "source-only staging must not allocate a TxnOverlay"
    );

    let finished = core
        .staged_sources
        .remove(&(txn_id, stage_id))
        .expect("staged source")
        .finish()
        .expect("finish");
    assert_eq!(finished.total_rows, 5);
    assert!(!finished.any_spilled);

    let null_rows: Vec<(u64, Vec<u8>)> = finished
        .null_partition
        .into_iter()
        .expect("null iter")
        .collect::<crate::Result<Vec<_>>>()
        .expect("collect null");
    let null_indices: Vec<u64> = null_rows.iter().map(|(idx, _)| *idx).collect();
    assert_eq!(null_indices, vec![1, 3]);

    let expected_p0 =
        (nodedb_query::partition_hash(&page0[0], &["k"]).expect("h0") % PARTITIONS as u64) as usize;
    let expected_p2 =
        (nodedb_query::partition_hash(&page0[2], &["k"]).expect("h2") % PARTITIONS as u64) as usize;
    let expected_p4 =
        (nodedb_query::partition_hash(&page1[1], &["k"]).expect("h4") % PARTITIONS as u64) as usize;

    let mut seen_non_null = Vec::new();
    for (part_idx, part) in finished.partitions.into_iter().enumerate() {
        for item in part.into_iter().expect("part iter") {
            let (global_idx, row_bytes) = item.expect("decode item");
            let expected_part = match global_idx {
                0 => expected_p0,
                2 => expected_p2,
                4 => expected_p4,
                other => panic!("unexpected non-null index {other}"),
            };
            assert_eq!(part_idx, expected_part);
            seen_non_null.push((global_idx, row_bytes));
        }
    }
    assert_eq!(seen_non_null.len(), 3);
}

#[test]
fn cross_type_keys_colocate_and_spill_cleans_up_on_drop_overlay() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    // Lower budget so `per_partition_budget` clamps to MIN_PART_BUDGET_BYTES (64 KiB).
    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    let task = make_default_task();
    let txn_id = TxnId::new(102);
    let stage_id = 9;

    // Cross-type equivalent numeric join keys: 5, 5.0, Decimal('5'), Decimal('5.0'), Decimal('5.00').
    let pad = "p".repeat(16 * 1024);
    let rows = vec![
        msgpack_row(vec![
            ("k", Value::Integer(5)),
            ("pad", Value::String(pad.clone())),
        ]),
        msgpack_row(vec![
            ("k", Value::Float(5.0)),
            ("pad", Value::String(pad.clone())),
        ]),
        msgpack_row(vec![
            ("k", Value::Decimal(Decimal::new(5, 0))),
            ("pad", Value::String(pad.clone())),
        ]),
        msgpack_row(vec![
            ("k", Value::Decimal(Decimal::new(50, 1))),
            ("pad", Value::String(pad.clone())),
        ]),
        msgpack_row(vec![
            ("k", Value::Decimal(Decimal::new(500, 2))),
            ("pad", Value::String(pad)),
        ]),
    ];
    let resp = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "src",
            join_col: "k",
            page_index: 0,
            rows: &rows,
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let staged = core
        .staged_sources
        .get(&(txn_id, stage_id))
        .expect("staged source");
    assert!(
        staged.any_spilled,
        "5 * 16 KiB > 64 KiB must spill one partition"
    );
    let non_empty_slots = staged.partitions.iter().filter(|s| !s.is_empty()).count();
    assert_eq!(
        non_empty_slots, 1,
        "Integer/Float/Decimal 5 keys must all co-locate into one partition"
    );
    let spill_dir = source_spill_dir(&core.data_dir, core.core_id, txn_id, stage_id);
    assert!(spill_dir.is_dir(), "spill directory must exist on disk");

    // Re-finish a clone check? Instead verify DropTxnOverlay drops the source stage + spill dir.
    let drop_resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id });
    assert_eq!(drop_resp.status, Status::Ok, "{:?}", drop_resp.error_code);
    assert!(!core.staged_sources.contains_key(&(txn_id, stage_id)));
    assert!(
        !spill_dir.exists(),
        "DropTxnOverlay must remove {}",
        spill_dir.display()
    );
}

#[test]
fn stage_source_page_rejects_bad_page_order_and_mismatched_metadata() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let task = make_default_task();
    let txn_id = TxnId::new(103);
    let stage_id = 11;
    let row = vec![msgpack_row(vec![("id", Value::Integer(1))])];

    // Missing page 0 fails cleanly without inserting a broken entry.
    let err_missing0 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "s",
            join_col: "id",
            page_index: 1,
            rows: &row,
        },
    );
    assert_eq!(err_missing0.status, Status::Error);
    assert!(!core.staged_sources.contains_key(&(txn_id, stage_id)));

    let ok0 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "s",
            join_col: "id",
            page_index: 0,
            rows: &row,
        },
    );
    assert_eq!(ok0.status, Status::Ok);

    // Out-of-order page_index rejected.
    let err_oob = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "s",
            join_col: "id",
            page_index: 2,
            rows: &row,
        },
    );
    assert_eq!(err_oob.status, Status::Error);

    // Source label mismatch rejected.
    let err_label = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "other_source",
            join_col: "id",
            page_index: 1,
            rows: &row,
        },
    );
    assert_eq!(err_label.status, Status::Error);

    // Join column mismatch rejected.
    let err_col = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id,
            source_label: "s",
            join_col: "other_col",
            page_index: 1,
            rows: &row,
        },
    );
    assert_eq!(err_col.status, Status::Error);
}

#[test]
fn stage_source_spill_enforces_quota_and_releases_on_error_and_drop() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    core.query_tuning.max_scan_result_bytes = 64 * 1024;
    let task = make_default_task();
    core.spill_quota
        .set_tenant_limit(task.request.tenant_id, 96 * 1024);

    let pad = "q".repeat(16 * 1024);
    let page0: Vec<Vec<u8>> = (0..5)
        .map(|i| {
            msgpack_row(vec![
                ("k", Value::Integer(7)),
                ("i", Value::Integer(i)),
                ("pad", Value::String(pad.clone())),
            ])
        })
        .collect();
    let txn_id = TxnId::new(201);
    let r0 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id: 1,
            source_label: "src",
            join_col: "k",
            page_index: 0,
            rows: &page0,
        },
    );
    assert_eq!(r0.status, Status::Ok, "{:?}", r0.error_code);
    assert!(
        core.spill_quota.active_bytes(task.request.tenant_id) > 0,
        "spilled source partition must charge tenant spill quota"
    );

    let r1 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id,
            stage_id: 1,
            source_label: "src",
            join_col: "k",
            page_index: 1,
            rows: &page0,
        },
    );
    assert_eq!(r1.status, Status::Error);
    assert!(matches!(
        r1.error_code.as_deref(),
        Some(ErrorCode::ExecutionLimitExceeded { .. })
    ));
    assert_eq!(
        core.spill_quota.active_bytes(task.request.tenant_id),
        0,
        "quota rejection must drop partial staged source and release all bytes"
    );

    // Also verify DropTxnOverlay releases active source-spill bytes when staging finishes.
    let txn_ok = TxnId::new(202);
    let ok0 = core.execute_stage_source_page(
        &task,
        SourcePageInput {
            txn_id: txn_ok,
            stage_id: 1,
            source_label: "src",
            join_col: "k",
            page_index: 0,
            rows: &page0,
        },
    );
    assert_eq!(ok0.status, Status::Ok, "{:?}", ok0.error_code);
    assert!(core.spill_quota.active_bytes(task.request.tenant_id) > 0);
    let drop_resp = core.dispatch_meta(&task, TID, &MetaOp::DropTxnOverlay { txn_id: txn_ok });
    assert_eq!(drop_resp.status, Status::Ok, "{:?}", drop_resp.error_code);
    assert_eq!(core.spill_quota.active_bytes(task.request.tenant_id), 0);
}
