// SPDX-License-Identifier: BUSL-1.1

//! The native RANGE scan and the sync shape snapshot under the scan byte
//! budget, with and without a transaction overlay.
//!
//! A snapshot reads every current row through a RANGE scan with no `field`.
//! It returns every row, or fails with `ResourcesExhausted`. A row count
//! derived from the budget never cuts it short. Tiny rows, under 16 bytes
//! each with their key, are the case such a cut drops rows on.
//!
//! In a transaction, each base row is resolved against the staged writes
//! before it counts. A staged delete never shrinks the answer below the rows
//! the transaction sees.

use nodedb::bridge::envelope::{ErrorCode, Request, Response, Status};
use nodedb::data::executor::response_codec::{
    RowContext, StampedRow, decode_row_payload_to_json, scan_stamped_rows,
};
use nodedb::types::TxnId;
use nodedb_physical::physical_plan::{
    DocumentOp, EnforcementOptions, MetaOp, PhysicalPlan, StorageMode,
};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::helpers::{TestCtx, make_ctx, make_request, send_ok, send_raw};

/// The rows each test seeds. More than the 1000-row floor a budget-derived
/// row cut keeps, so such a cut drops rows.
const ROWS: u32 = 2000;

/// The bytes each scanned row's storage key adds to the budget.
const KEY_BYTES: usize = 8;

fn coll(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn msgpack(value: serde_json::Value) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&value).expect("encode msgpack")
}

fn register_schemaless(ctx: &mut TestCtx, collection: &str) {
    send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Document(DocumentOp::Register {
            collection: coll(collection),
            indexes: Vec::new(),
            crdt_enabled: false,
            storage_mode: StorageMode::Schemaless,
            enforcement: Box::new(EnforcementOptions::default()),
            bitemporal: false,
            conflict_policy: None,
            timeseries: None,
            vector_primary: None,
            vector_fields: Vec::new(),
            declared_columns: Vec::new(),
            declared_key: None,
            text_fields: nodedb_physical::physical_plan::TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::ZERO,
            digest: 0,
            added_columns: Vec::new(),
            pending: None,
        }),
    );
}

/// Insert `ROWS` empty documents under surrogates `1..=ROWS`.
fn seed_tiny_rows(ctx: &mut TestCtx, collection: &str) {
    let documents: Vec<(String, Vec<u8>)> = (1..=ROWS)
        .map(|i| (format!("d{i}"), msgpack(serde_json::json!({}))))
        .collect();
    let surrogates: Vec<Surrogate> = (1..=ROWS).map(Surrogate::new).collect();
    send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: coll(collection),
            valid_times: vec![Default::default(); documents.len()],
            documents,
            if_absent: false,
            surrogates,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        }),
    );
}

fn set_budget(ctx: &mut TestCtx, bytes: usize) {
    ctx.core
        .set_query_tuning(nodedb_types::config::tuning::QueryTuning {
            max_scan_result_bytes: bytes,
            ..nodedb_types::config::tuning::QueryTuning::default()
        });
}

/// Send `plan` under `txn`, or outside any transaction when `txn` is `None`.
fn send(ctx: &mut TestCtx, txn: Option<TxnId>, plan: PhysicalPlan) -> Response {
    let Some(txn_id) = txn else {
        return send_raw(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, plan);
    };
    let request = Request {
        txn_id: Some(txn_id),
        ..make_request(plan)
    };
    ctx.tx
        .try_push(nodedb::bridge::dispatch::BridgeRequest::unfloored(request))
        .expect("push request");
    ctx.core.tick();
    ctx.rx.try_pop().expect("pop response").inner
}

/// The RANGE scan a sync shape snapshot sends: every row, stamped.
fn snapshot_plan(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::RangeScan {
        collection: coll(collection),
        field: String::new(),
        lower: None,
        upper: None,
        limit: usize::MAX,
        rls_filters: Vec::new(),
        with_valid_time: true,
        lower_inclusive: true,
        upper_inclusive: false,
        ascending: true,
        codec_encoded: false,
        filters: Vec::new(),
        offset: 0,
        sys_cutoff: None,
        projection: Vec::new(),
    })
}

fn snapshot_rows(ctx: &mut TestCtx, txn: Option<TxnId>, collection: &str) -> Vec<StampedRow> {
    let resp = send(ctx, txn, snapshot_plan(collection));
    assert_eq!(resp.status, Status::Ok, "snapshot: {:?}", resp.error_code);
    scan_stamped_rows(&resp.payload).expect("stamped rows decode")
}

fn assert_exhausted(resp: &Response) {
    assert_eq!(resp.status, Status::Error, "an over-budget scan fails");
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::ResourcesExhausted),
        "an over-budget scan fails with the typed budget error"
    );
}

/// The budget bytes `rows` charge: each stored body plus its key.
fn charged_bytes(rows: &[StampedRow]) -> usize {
    rows.iter().map(|row| row.data.len() + KEY_BYTES).sum()
}

/// Seed tiny rows and return the exact bytes the whole snapshot charges.
fn seed_and_measure(ctx: &mut TestCtx, collection: &str) -> usize {
    register_schemaless(ctx, collection);
    seed_tiny_rows(ctx, collection);
    let rows = snapshot_rows(ctx, None, collection);
    assert_eq!(
        rows.len(),
        ROWS as usize,
        "the default budget holds every row"
    );
    let total = charged_bytes(&rows);
    // The premise of the cut: rows smaller than the 16 bytes a
    // budget-derived row count assumes.
    assert!(
        total < 16 * ROWS as usize,
        "each seeded row charges under 16 bytes, got {total} for {ROWS} rows"
    );
    total
}

fn stage_delete(ctx: &mut TestCtx, txn: TxnId, collection: &str, surrogate: u32) {
    let doc_id = format!("d{surrogate}");
    let plan = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: coll(collection),
            document_id: doc_id.clone(),
            surrogate: Some(Surrogate::new(surrogate)),
            pk_bytes: doc_id.into_bytes(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
        })),
        check_facts: Vec::new(),
    });
    let resp = send(ctx, Some(txn), plan);
    assert_eq!(
        resp.status,
        Status::Ok,
        "stage delete: {:?}",
        resp.error_code
    );
}

fn put_plan(collection: &str, doc_id: &str, score: &str, surrogate: u32) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointPut {
        collection: coll(collection),
        document_id: doc_id.into(),
        value: msgpack(serde_json::json!({ "id": doc_id, "score": score })),
        surrogate: Surrogate::new(surrogate),
        pk_bytes: doc_id.as_bytes().to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    })
}

/// A snapshot whose rows fit the budget exactly returns every row.
#[test]
fn snapshot_of_tiny_rows_within_budget_returns_every_row() {
    let mut ctx = make_ctx();
    let total = seed_and_measure(&mut ctx, "tiny");
    set_budget(&mut ctx, total);
    let rows = snapshot_rows(&mut ctx, None, "tiny");
    assert_eq!(
        rows.len(),
        ROWS as usize,
        "a snapshot that fits the budget returns every row"
    );
}

/// A snapshot one byte over the budget fails. It never returns a prefix.
#[test]
fn snapshot_of_tiny_rows_over_budget_fails() {
    let mut ctx = make_ctx();
    let total = seed_and_measure(&mut ctx, "tiny");
    set_budget(&mut ctx, total - 1);
    let resp = send(&mut ctx, None, snapshot_plan("tiny"));
    assert_exhausted(&resp);
}

/// A snapshot inside a transaction hides the staged deletes and returns
/// every other row.
#[test]
fn snapshot_in_txn_with_staged_deletes_returns_every_visible_row() {
    let mut ctx = make_ctx();
    let total = seed_and_measure(&mut ctx, "tiny");
    set_budget(&mut ctx, total);
    let txn = TxnId::new(1);
    let deleted = [1u32, 2, 3];
    for surrogate in deleted {
        stage_delete(&mut ctx, txn, "tiny", surrogate);
    }
    let rows = snapshot_rows(&mut ctx, Some(txn), "tiny");
    assert_eq!(
        rows.len(),
        ROWS as usize - deleted.len(),
        "the snapshot returns every row the transaction did not delete"
    );
    // A row with no `id` field is named by its decimal surrogate.
    for surrogate in deleted {
        let minted = surrogate.to_string();
        let user = format!("d{surrogate}");
        assert!(
            rows.iter().all(|row| row.id != minted && row.id != user),
            "staged delete of row {surrogate} hides it"
        );
    }
}

/// A snapshot inside a transaction whose visible rows exceed the budget
/// fails. It never returns a prefix.
#[test]
fn snapshot_in_txn_over_budget_fails() {
    let mut ctx = make_ctx();
    let total = seed_and_measure(&mut ctx, "tiny");
    set_budget(&mut ctx, total / 2);
    let txn = TxnId::new(1);
    stage_delete(&mut ctx, txn, "tiny", 1);
    let resp = send(&mut ctx, Some(txn), snapshot_plan("tiny"));
    assert_exhausted(&resp);
}

/// The `score` values a ranged scan returns, in answer order.
fn range_scores(
    ctx: &mut TestCtx,
    txn: TxnId,
    collection: &str,
    bounds: (&[u8], &[u8]),
    limit: usize,
) -> Vec<String> {
    let plan = PhysicalPlan::Document(DocumentOp::RangeScan {
        collection: coll(collection),
        field: "score".into(),
        lower: Some(bounds.0.to_vec()),
        upper: Some(bounds.1.to_vec()),
        limit,
        rls_filters: Vec::new(),
        with_valid_time: false,
        lower_inclusive: true,
        upper_inclusive: false,
        ascending: true,
        codec_encoded: false,
        filters: Vec::new(),
        offset: 0,
        sys_cutoff: None,
        projection: Vec::new(),
    });
    let resp = send(ctx, Some(txn), plan);
    assert_eq!(resp.status, Status::Ok, "range scan: {:?}", resp.error_code);
    let json = decode_row_payload_to_json(&resp.payload, RowContext::ScanEnvelope)
        .expect("range scan rows decode");
    let rows: Vec<serde_json::Value> = serde_json::from_str(&json).expect("rows parse");
    rows.iter()
        .map(|row| {
            row["data"]["score"]
                .as_str()
                .expect("each row carries its score")
                .to_string()
        })
        .collect()
}

/// A ranged scan inside a transaction hides a staged delete, reads a staged
/// replacement, adds a staged insert, then sorts and caps the result.
#[test]
fn ranged_scan_in_txn_resolves_every_staged_write() {
    let mut ctx = make_ctx();
    register_schemaless(&mut ctx, "scores");
    for (i, score) in ["010", "020", "030", "040"].iter().enumerate() {
        let surrogate = i as u32 + 1;
        let plan = put_plan("scores", &format!("d{surrogate}"), score, surrogate);
        send_ok(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, plan);
    }
    let txn = TxnId::new(7);
    // d2 (020) leaves the answer.
    stage_delete(&mut ctx, txn, "scores", 2);
    // d4 (040) moves into range as 025.
    let staged_moves = [("d4", "025", 4u32), ("d5", "035", 5u32)];
    for (doc_id, score, surrogate) in staged_moves {
        let plan = PhysicalPlan::Meta(MetaOp::StageWrite {
            plan: Box::new(put_plan("scores", doc_id, score, surrogate)),
            check_facts: Vec::new(),
        });
        let resp = send(&mut ctx, Some(txn), plan);
        assert_eq!(resp.status, Status::Ok, "stage put: {:?}", resp.error_code);
    }
    let bounds: (&[u8], &[u8]) = (b"020", b"040");
    assert_eq!(
        range_scores(&mut ctx, txn, "scores", bounds, 100),
        vec!["025", "030", "035"],
        "the scan sees the staged delete, replacement and insert"
    );
    assert_eq!(
        range_scores(&mut ctx, txn, "scores", bounds, 2),
        vec!["025", "030"],
        "the limit caps the sorted answer"
    );
}
