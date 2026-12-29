// SPDX-License-Identifier: BUSL-1.1

//! A KV scan with `sync_envelopes` answers stamped sync envelopes.
//!
//! Each envelope's `id` is the entry's own key. A body cell named `key`
//! never names the row. A KV row keeps no valid interval, so every envelope
//! names all time. A scan without the flag answers bare rows.

use nodedb::bridge::envelope::{ErrorCode, Status};
use nodedb::data::executor::response_codec::scan_stamped_rows;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, SortKeySpec};
use nodedb_types::{DatabaseId, QualifiedCollection};

use super::helpers::*;

const COLLECTION: &str = "envelopes";

/// Put `body` under `key` raw, as a native KV put stores it.
fn put(ctx: &mut TestCtx, key: &str, body: serde_json::Value) {
    send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            key: key.as_bytes().to_vec(),
            value: nodedb_types::json_to_msgpack(&body).expect("encode body"),
            ttl_ms: 0,
            surrogate: nodedb_test_support::kv_rows::kv_row_surrogate(key.as_bytes()),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        }),
    );
}

fn scan(sync_envelopes: bool, sort_keys: Vec<SortKeySpec>) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Scan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        cursor: Vec::new(),
        count: usize::MAX,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        match_pattern: None,
        sort_keys,
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        sync_envelopes,
        include_cursor: false,
    })
}

#[test]
fn an_envelope_is_named_by_its_entry_key_not_a_body_key_cell() {
    let mut ctx = make_ctx();
    put(
        &mut ctx,
        "real",
        serde_json::json!({ "key": "decoy", "v": "a" }),
    );
    put(&mut ctx, "plain", serde_json::json!({ "v": "b" }));

    let payload = send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        scan(true, Vec::new()),
    );
    let mut rows = scan_stamped_rows(&payload).expect("envelopes split");
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
    assert_eq!(ids, vec!["plain", "real"]);
    for row in &rows {
        assert_eq!(
            (row.valid_from_ms, row.valid_until_ms),
            (i64::MIN, i64::MAX)
        );
    }
    // The stored body travels whole, its own `key` cell included.
    let real = nodedb_types::json_from_msgpack(&rows[1].data).expect("decode body");
    assert_eq!(real["key"], "decoy");
    assert_eq!(real["v"], "a");
}

#[test]
fn a_scan_without_the_flag_answers_bare_rows() {
    let mut ctx = make_ctx();
    put(&mut ctx, "k1", serde_json::json!({ "v": "a" }));

    let payload = send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        scan(false, Vec::new()),
    );
    assert!(
        scan_stamped_rows(&payload).is_err(),
        "a bare row is no stamped envelope"
    );
    let rows = payload_value(&payload);
    let rows = rows.as_array().expect("a row array");
    assert_eq!(rows.len(), 1);
}

#[test]
fn an_envelope_scan_with_a_sort_is_refused() {
    let mut ctx = make_ctx();
    put(&mut ctx, "k1", serde_json::json!({ "v": "a" }));

    let sort = vec![SortKeySpec::column("v", true)];
    let resp = send_raw(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, scan(true, sort));
    assert_eq!(resp.status, Status::Error);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::Unsupported { .. })
        ),
        "got {:?}",
        resp.error_code
    );
}
