// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for MATCH `RETURN` aggregate parsing, grouping, and execution.

use std::collections::{HashMap, HashSet};

use nodedb_types::{DatabaseId, TenantId, Value};

use super::super::super::compiler::parse;
use super::super::core::MatchExecCtx;
use super::super::core::triple::tests::{make_sparse, props_for};
use super::super::expansion::VarLenCaps;
use super::super::late_tail::{execute_and_finish, finish_deferred_rows};
use super::super::properties::PrefetchedDocs;
use super::super::row::row_fingerprint;
use super::super::types::BindingRow;
use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};

fn store_with_edges(
    edges: &[(&str, &str, &str, &str, Option<i64>)],
) -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    for (ord, &(src, label, dst, eid, w)) in (1i64..).zip(edges) {
        let image = match w {
            Some(val) => {
                let fields = HashMap::from([("w".to_string(), Value::Integer(val))]);
                nodedb_graph::encode_edge_properties(fields).unwrap()
            }
            None => Vec::new(),
        };
        store
            .put_edge_versioned(
                EdgeRef::new(
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "col",
                    src,
                    label,
                    dst,
                )
                .with_id(eid),
                &image,
                ord,
                ord,
                i64::MAX,
            )
            .unwrap();
    }
    (store, dir)
}

fn run_agg(edges: &[(&str, &str, &str, &str, Option<i64>)], sql: &str) -> Vec<BindingRow> {
    let (store, _dir) = store_with_edges(edges);
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse(sql).unwrap();
    execute_and_finish(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
}

#[test]
fn unsupported_function_in_return_refused_with_feature_not_supported() {
    let err = parse("MATCH (a)-[:k]->(b) RETURN collect(b)").unwrap_err();
    assert!(
        matches!(err, crate::Error::FeatureNotSupported { .. }),
        "expected FeatureNotSupported, got {err:?}"
    );
    let err_order = parse("MATCH (a)-[:k]->(b) RETURN a ORDER BY foo(a)").unwrap_err();
    assert!(
        matches!(err_order, crate::Error::FeatureNotSupported { .. }),
        "expected FeatureNotSupported in ORDER BY, got {err_order:?}"
    );
}

#[test]
fn malformed_aggregate_calls_rejected() {
    for sql in [
        "MATCH (a)-[:k]->(b) RETURN sum(*)",
        "MATCH (a)-[:k]->(b) RETURN count()",
        "MATCH (a)-[:k]->(b) RETURN count(DISTINCT *)",
        "MATCH (a)-[:k]->(b) RETURN count(a, b)",
        "MATCH (a)-[:k]->(b) RETURN sum(count(*))",
        "MATCH (a)-[:k]->(b) RETURN a ORDER BY count(*)",
    ] {
        let err = parse(sql).unwrap_err();
        assert!(
            matches!(err, crate::Error::BadRequest { .. }),
            "`{sql}`: expected BadRequest, got {err:?}"
        );
    }
}

#[test]
fn zero_matches_with_and_without_group_keys() {
    let edges = [("a", "k", "b", "", Some(5))];
    let ungrouped = run_agg(
        &edges,
        "MATCH (a)-[r:k]->(b) IN 'col' WHERE r.w > 100 \
         RETURN count(*) AS c, count(r.w) AS cw, sum(r.w) AS s, min(r.w) AS mi, max(r.w) AS ma, avg(r.w) AS av",
    );
    assert_eq!(ungrouped.len(), 1);
    assert_eq!(ungrouped[0]["c"], Value::Integer(0));
    assert_eq!(ungrouped[0]["cw"], Value::Integer(0));
    assert_eq!(ungrouped[0]["s"], Value::Null);
    assert_eq!(ungrouped[0]["mi"], Value::Null);
    assert_eq!(ungrouped[0]["ma"], Value::Null);
    assert_eq!(ungrouped[0]["av"], Value::Null);

    let grouped = run_agg(
        &edges,
        "MATCH (a)-[r:k]->(b) IN 'col' WHERE r.w > 100 RETURN a, count(*) AS c",
    );
    assert!(grouped.is_empty(), "grouped 0 matches must return 0 rows");
}

#[test]
fn count_sum_min_max_avg_and_distinct_ignore_nulls() {
    let edges = [
        ("a", "k", "b1", "", Some(2)),
        ("a", "k", "b2", "", Some(2)),
        ("a", "k", "b3", "", Some(8)),
        ("a", "k", "b4", "", None),
    ];
    let rows = run_agg(
        &edges,
        "MATCH (a)-[r:k]->(b) IN 'col' \
         RETURN a, count(*) AS total, count(r.w) AS non_null, count(DISTINCT r.w) AS dist_w, \
         sum(r.w) AS sum_w, sum(DISTINCT r.w) AS sum_dist, min(r.w) AS mi, max(r.w) AS ma, avg(r.w) AS av",
    );
    assert_eq!(rows.len(), 1);
    let r = &rows[0];
    assert_eq!(r["a"], Value::String("a".into()));
    assert_eq!(r["total"], Value::Integer(4));
    assert_eq!(r["non_null"], Value::Integer(3));
    assert_eq!(r["dist_w"], Value::Integer(2));
    assert_eq!(r["sum_w"], Value::Integer(12));
    assert_eq!(r["sum_dist"], Value::Integer(10));
    assert_eq!(r["mi"], Value::Integer(2));
    assert_eq!(r["ma"], Value::Integer(8));
    assert_eq!(
        r["av"],
        Value::Decimal("4.00000000000000000000".parse().unwrap())
    );
}

#[test]
fn anonymous_middle_node_and_parallel_edges_survive_coordinator_dedup() {
    let edges = [
        ("a", "k", "m1", "", None),
        ("a", "k", "m2", "", None),
        ("m1", "k", "b", "", None),
        ("m2", "k", "b", "", None),
        ("x", "p", "y", "e1", Some(10)),
        ("x", "p", "y", "e2", Some(20)),
        ("x", "p", "y", "", Some(5)),
    ];
    let (store, _dir) = store_with_edges(&edges);
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);

    let dedup_and_finish = |sql: &str| {
        let query = parse(sql).unwrap();
        let out = super::super::core::execute(
            &query,
            MatchExecCtx {
                csr: &csr,
                edge_store: &store,
                frontier_bitmap: None,
                is_remote_node: None,
                varlen_caps: VarLenCaps::default(),
                props: &props,
                overlay: None,
            },
        )
        .unwrap();
        let mut seen = HashSet::new();
        let deduped: Vec<BindingRow> = out
            .rows
            .into_iter()
            .filter(|r| seen.insert(row_fingerprint(r).unwrap()))
            .collect();
        finish_deferred_rows(&query, deduped, &PrefetchedDocs::new(Some("col".into()))).unwrap()
    };

    let anon_mid =
        dedup_and_finish("MATCH (a)-[]->()-[]->(b) IN 'col' RETURN a, b, count(*) AS paths");
    assert_eq!(anon_mid.len(), 1);
    assert_eq!(anon_mid[0]["a"], Value::String("a".into()));
    assert_eq!(anon_mid[0]["b"], Value::String("b".into()));
    assert_eq!(anon_mid[0]["paths"], Value::Integer(2));

    let parallel = dedup_and_finish("MATCH (a)-[:p]->(b) IN 'col' RETURN a, b, count(*) AS c");
    assert_eq!(parallel.len(), 1);
    assert_eq!(parallel[0]["c"], Value::Integer(3));

    let parallel_named = dedup_and_finish(
        "MATCH (a)-[r:p]->(b) IN 'col' RETURN a, b, count(*) AS c, sum(r.w) AS s, count(DISTINCT id(r)) AS eids",
    );
    assert_eq!(parallel_named.len(), 1);
    assert_eq!(parallel_named[0]["c"], Value::Integer(3));
    assert_eq!(parallel_named[0]["s"], Value::Integer(35));
    assert_eq!(parallel_named[0]["eids"], Value::Integer(3));

    // Undirected edges between opposing directed edges keep distinct identities.
    let bidir = [("u", "k", "v", "", None), ("v", "k", "u", "", None)];
    let (bstore, _bdir) = store_with_edges(&bidir);
    let bcsr = crate::engine::graph::csr::rebuild::rebuild_from_store(&bstore).unwrap();
    let bprops = props_for(&sparse, &bcsr);
    let bq =
        parse("MATCH (a)-[r:k]-(b) IN 'col' WHERE a = 'u' RETURN a, b, count(*) AS c").unwrap();
    let bout = super::super::core::execute(
        &bq,
        MatchExecCtx {
            csr: &bcsr,
            edge_store: &bstore,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props: &bprops,
            overlay: None,
        },
    )
    .unwrap();
    let mut bseen = HashSet::new();
    let bdedup: Vec<BindingRow> = bout
        .rows
        .into_iter()
        .filter(|r| bseen.insert(row_fingerprint(r).unwrap()))
        .collect();
    let brows =
        finish_deferred_rows(&bq, bdedup, &PrefetchedDocs::new(Some("col".into()))).unwrap();
    assert_eq!(brows.len(), 1);
    assert_eq!(brows[0]["c"], Value::Integer(2));
}

#[test]
fn order_by_aggregate_alias_with_limit_and_offset() {
    let edges = [
        ("a", "k", "b", "1", None),
        ("a", "k", "b", "2", None),
        ("a", "k", "b", "3", None),
        ("c", "k", "d", "1", None),
        ("e", "k", "f", "1", None),
        ("e", "k", "f", "2", None),
    ];
    let rows = run_agg(
        &edges,
        "MATCH (a)-[:k]->(b) IN 'col' RETURN a, count(*) AS paths ORDER BY paths DESC, a ASC LIMIT 2",
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["a"], Value::String("a".into()));
    assert_eq!(rows[0]["paths"], Value::Integer(3));
    assert_eq!(rows[1]["a"], Value::String("e".into()));
    assert_eq!(rows[1]["paths"], Value::Integer(2));
}
