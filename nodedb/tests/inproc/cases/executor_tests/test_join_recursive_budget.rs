// SPDX-License-Identifier: BUSL-1.1

//! Recursive CTE scans and joins under the scan byte budget.
//!
//! Each read with no row limit charges every kept row to the budget. Within
//! the budget every row comes back. Past it the read fails with
//! `ResourcesExhausted`. A grace hash join whose build side passes the
//! budget spills to disk and answers every row. No read answers a short
//! `Ok`.

use nodedb::bridge::envelope::{ErrorCode, Response, Status};
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, QueryOp};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::helpers::{TestCtx, make_ctx, payload_value, send_ok, send_raw};

/// The rows each side holds. More than the 1000-row floor a budget-derived
/// row cut keeps.
const ROWS: u32 = 2000;

/// A budget far below what any side of `ROWS` rows charges.
const TINY_BUDGET: usize = 512;

fn coll(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn set_budget(ctx: &mut TestCtx, bytes: usize) {
    ctx.core
        .set_query_tuning(nodedb_types::config::tuning::QueryTuning {
            max_scan_result_bytes: bytes,
            ..nodedb_types::config::tuning::QueryTuning::default()
        });
}

/// Insert `ROWS` rows `{k: i}` under surrogates `first..first + ROWS`.
fn seed(ctx: &mut TestCtx, collection: &str, first: u32) {
    let documents: Vec<(String, Vec<u8>)> = (0..ROWS)
        .map(|i| {
            let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "k": i }))
                .expect("encode msgpack");
            (format!("{collection}{i}"), body)
        })
        .collect();
    let surrogates: Vec<Surrogate> = (0..ROWS).map(|i| Surrogate::new(first + i)).collect();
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

/// Two collections of `ROWS` rows each, `{k: i}` on both sides.
fn seed_sides(ctx: &mut TestCtx) {
    seed(ctx, "jl", 1);
    seed(ctx, "jr", 1 + ROWS);
}

fn row_count(payload: &[u8]) -> usize {
    payload_value(payload).as_array().map_or(0, Vec::len)
}

fn assert_exhausted(resp: &Response, what: &str) {
    assert_eq!(
        resp.status,
        Status::Error,
        "{what}: an over-budget read fails"
    );
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::ResourcesExhausted),
        "{what}: an over-budget read fails with the typed budget error"
    );
}

/// The rows `plan` answers with the budget off, then with `budget` set.
fn rows_unbounded_then_at(ctx: &mut TestCtx, plan: PhysicalPlan, budget: usize) -> Response {
    set_budget(ctx, 0);
    let unbounded = send_ok(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, plan.clone());
    assert_eq!(
        row_count(&unbounded),
        ROWS as usize,
        "every row with no budget"
    );
    set_budget(ctx, budget);
    send_raw(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, plan)
}

fn recursive_scan() -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::RecursiveScan {
        collection: coll("jl"),
        rls_filters: Vec::new(),
        base_filters: Vec::new(),
        recursive_filters: Vec::new(),
        join_link: None,
        max_iterations: 10,
        distinct: true,
        limit: usize::MAX,
        step: nodedb_physical::physical_plan::RecursiveStep::default(),
        input: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn sort_merge(limit: usize) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::SortMergeJoin {
        left_collection: coll("jl"),
        right_collection: coll("jr"),
        on: vec![("k".into(), "k".into())],
        join_type: "inner".into(),
        limit,
        pre_sorted: false,
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_input: None,
        right_input: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

/// A hash join over two local sides: the grace-hash path.
fn hash_join(limit: usize) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: coll("jl"),
        right_collection: coll("jr"),
        left_alias: None,
        right_alias: None,
        on: vec![("k".into(), "k".into())],
        join_type: "inner".into(),
        limit,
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
    })
}

/// A recursive CTE over a collection past the budget fails. It never folds
/// a prefix of the collection.
#[test]
fn recursive_scan_over_budget_fails() {
    let mut ctx = make_ctx();
    seed(&mut ctx, "jl", 1);
    let resp = rows_unbounded_then_at(&mut ctx, recursive_scan(), TINY_BUDGET);
    assert_exhausted(&resp, "recursive scan");
}

/// A sort-merge join whose side passes the budget fails. It never joins a
/// prefix of the side.
#[test]
fn sort_merge_join_over_budget_fails() {
    let mut ctx = make_ctx();
    seed_sides(&mut ctx);
    let resp = rows_unbounded_then_at(&mut ctx, sort_merge(usize::MAX), TINY_BUDGET);
    assert_exhausted(&resp, "sort-merge join");
}

/// A sort-merge join with a user LIMIT stays capped at the LIMIT.
#[test]
fn sort_merge_join_keeps_a_real_limit() {
    let mut ctx = make_ctx();
    seed_sides(&mut ctx);
    let payload = send_ok(&mut ctx.core, &mut ctx.tx, &mut ctx.rx, sort_merge(10));
    assert_eq!(row_count(&payload), 10, "the LIMIT caps the join");
}

/// A grace hash join with a real LIMIT and a build side past the budget
/// spills, then answers every row.
#[test]
fn grace_hash_join_over_budget_spills_and_completes() {
    let mut ctx = make_ctx();
    seed_sides(&mut ctx);
    let resp = rows_unbounded_then_at(&mut ctx, hash_join(1_000_000), TINY_BUDGET);
    assert_eq!(resp.status, Status::Ok, "spill: {:?}", resp.error_code);
    assert_eq!(
        row_count(&resp.payload),
        ROWS as usize,
        "the spilled join answers every row"
    );
}

/// A grace hash join with no LIMIT whose output passes the budget fails. It
/// never answers a prefix of the output.
#[test]
fn grace_hash_join_output_over_budget_fails() {
    let mut ctx = make_ctx();
    seed_sides(&mut ctx);
    let resp = rows_unbounded_then_at(&mut ctx, hash_join(usize::MAX), TINY_BUDGET);
    assert_exhausted(&resp, "grace hash join output");
}

/// Each join with no LIMIT and a budget that holds its rows answers every
/// row.
#[test]
fn joins_within_budget_answer_every_row() {
    let mut ctx = make_ctx();
    seed_sides(&mut ctx);
    // Generous for 2000 two-column rows, sides and output alike.
    let budget = 4 * 1024 * 1024;
    for plan in [
        recursive_scan(),
        sort_merge(usize::MAX),
        hash_join(usize::MAX),
    ] {
        let resp = rows_unbounded_then_at(&mut ctx, plan, budget);
        assert_eq!(
            resp.status,
            Status::Ok,
            "within budget: {:?}",
            resp.error_code
        );
        assert_eq!(
            row_count(&resp.payload),
            ROWS as usize,
            "every row comes back"
        );
    }
}
