// SPDX-License-Identifier: BUSL-1.1

//! Inline hash join test: two pre-computed payloads joined with qualified left-side keys.

use super::super::helpers::{make_ctx, rows_json, send_ok};
use nodedb::data::executor::response_codec::{self, RowContext};
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, QueryOp};

use super::basic_scans::build_msgpack_map;

#[test]
fn inline_hash_join_honors_qualified_left_keys() {
    let mut ctx = make_ctx();

    for (idx, (id, name)) in [("u1", "Alice"), ("u2", "Bob")].into_iter().enumerate() {
        let doc = build_msgpack_map(&[("id", id), ("name", name)]);
        send_ok(
            &mut ctx.core,
            &mut ctx.tx,
            &mut ctx.rx,
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "users",
                ),
                document_id: id.into(),
                value: doc,
                surrogate: nodedb_types::Surrogate::new((idx as u32) + 1),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
        );
    }

    for (idx, (id, user_id, item)) in [("o1", "u1", "Book"), ("o2", "u2", "Pen")]
        .into_iter()
        .enumerate()
    {
        let doc = build_msgpack_map(&[("id", id), ("user_id", user_id), ("item", item)]);
        send_ok(
            &mut ctx.core,
            &mut ctx.tx,
            &mut ctx.rx,
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "orders",
                ),
                document_id: id.into(),
                value: doc,
                surrogate: nodedb_types::Surrogate::new((idx as u32) + 1),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
        );
    }

    for (idx, (id, order_id, amount)) in [("p1", "o1", "10"), ("p2", "o2", "25")]
        .into_iter()
        .enumerate()
    {
        let doc = build_msgpack_map(&[("id", id), ("order_id", order_id), ("amount", amount)]);
        send_ok(
            &mut ctx.core,
            &mut ctx.tx,
            &mut ctx.rx,
            PhysicalPlan::Document(DocumentOp::PointPut {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "payments",
                ),
                document_id: id.into(),
                value: doc,
                surrogate: nodedb_types::Surrogate::new((idx as u32) + 1),
                pk_bytes: Vec::new(),
                returning: None,
                rls_filters: Vec::new(),
                resolved_sum_targets: Vec::new(),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
                valid_time: Default::default(),
                expected_version: None,
            }),
        );
    }

    let left_data = send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "users",
            ),
            right_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "orders",
            ),
            left_alias: None,
            right_alias: None,
            on: vec![("id".into(), "user_id".into())],
            join_type: "inner".into(),
            limit: 100,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: None,
            right_input: None,
            left_bitmap: None,
            right_bitmap: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
            left_rows: Default::default(),
            right_rows: Default::default(),
        }),
    );

    let right_data = send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Document(DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "payments",
            ),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            limit: 100,
            offset: 0,
            sort_keys: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        }),
    );

    let payload = send_ok(
        &mut ctx.core,
        &mut ctx.tx,
        &mut ctx.rx,
        PhysicalPlan::Query(QueryOp::HashJoin {
            left_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "",
            ),
            right_collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "",
            ),
            left_alias: None,
            right_alias: None,
            on: vec![("orders.id".into(), "order_id".into())],
            join_type: "inner".into(),
            limit: 100,
            projection: Vec::new(),
            computed_projection: Vec::new(),
            join_filters: Vec::new(),
            post_filters: Vec::new(),
            left_input: Some(Box::new(PhysicalPlan::Query(QueryOp::ProviderScan {
                provider: None,
                rows: response_codec::flatten_rows_in_context(&left_data, RowContext::Flat)
                    .expect("join rows split"),
                sources: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
                system_time: nodedb_types::SystemTimeScope::Current,
                spill_path: None,
            }))),
            right_input: Some(Box::new(PhysicalPlan::Query(QueryOp::ProviderScan {
                provider: None,
                rows: response_codec::flatten_rows_in_context(
                    &right_data,
                    RowContext::ScanEnvelope,
                )
                .expect("document scan rows split"),
                sources: Vec::new(),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
                system_time: nodedb_types::SystemTimeScope::Current,
                spill_path: None,
            }))),
            left_bitmap: None,
            right_bitmap: None,
            left_rls_filters: Vec::new(),
            right_rls_filters: Vec::new(),
            left_scan_filters: Vec::new(),
            right_scan_filters: Vec::new(),
            left_rows: Default::default(),
            right_rows: Default::default(),
        }),
    );

    let json = rows_json(&payload);
    let parsed: Vec<serde_json::Value> =
        serde_json::from_str(&json).unwrap_or_else(|e| panic!("invalid JSON: {e}\nraw: {json}"));

    assert_eq!(
        parsed.len(),
        2,
        "expected 2 inline join rows, got {}. json={json}",
        parsed.len()
    );

    for row in &parsed {
        let obj = row.as_object().unwrap();
        assert!(obj.contains_key("users.id"), "missing users.id: {row}");
        assert!(obj.contains_key("orders.id"), "missing orders.id: {row}");
        assert!(
            !obj.keys().any(|k| k.starts_with("inline_left.")),
            "inline join should preserve existing left keys: {row}"
        );
    }
}
