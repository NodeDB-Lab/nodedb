// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_types::{DatabaseId, TenantId, Value};

use crate::engine::graph::csr::GraphOverlayDelta;
use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};
use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::core::MatchExecCtx;
use crate::engine::graph::pattern::executor::core::triple::tests::{make_sparse, props_for, s};
use crate::engine::graph::pattern::executor::edge_props::StagedEdgeProperties;
use crate::engine::graph::pattern::executor::expansion::VarLenCaps;
use crate::engine::graph::pattern::executor::late_tail::execute_and_finish;
use crate::engine::graph::pattern::executor::predicates::PropertyLookup;

fn store_with(edges: &[(&str, &str, &str, &str, &str, i64)]) -> (EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();
    for (ord, &(coll, src, label, dst, eid, price)) in (1i64..).zip(edges) {
        let fields = HashMap::from([("price".to_string(), Value::Integer(price))]);
        let image = nodedb_graph::encode_edge_properties(fields).unwrap();
        store
            .put_edge_versioned(
                EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), coll, src, label, dst)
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

#[test]
fn unnamed_parallel_edges_stay_distinct_and_distinct_collapses_them() {
    let (store, _dir) = store_with(&[
        ("col", "alice", "BUYS", "laptop", "p1", 100),
        ("col", "alice", "BUYS", "laptop", "p2", 200),
    ]);
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);

    let all_q = parse("MATCH (a)-[:BUYS]->(b) IN 'col' RETURN a, b").unwrap();
    let all = execute_and_finish(
        &all_q,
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
    assert_eq!(all.len(), 2);

    let distinct_q = parse("MATCH (a)-[:BUYS]->(b) IN 'col' RETURN DISTINCT a, b").unwrap();
    let distinct = execute_and_finish(
        &distinct_q,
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
    assert_eq!(distinct.len(), 1);
}

#[test]
fn trail_deduplicates_on_five_tuple_and_preserves_parallel_edges() {
    // Two parallel edges between alice -> laptop in `col`, plus one in `col2`.
    let (store, _dir) = store_with(&[
        ("col", "alice", "BUYS", "laptop", "p1", 10),
        ("col", "alice", "BUYS", "laptop", "p2", 20),
        ("col2", "alice", "BUYS", "laptop", "p1", 30),
    ]);
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);

    // Within `col`: undirected 2-hop cannot reuse p1 -> p1 or p2 -> p2,
    // so only (p1, p2) and (p2, p1) match.
    let q_scoped = parse(
        "MATCH (a)-[r1:BUYS]-(b)-[r2:BUYS]-(c) IN 'col' WHERE a = 'alice' RETURN id(r1), id(r2)",
    )
    .unwrap();
    let rows = execute_and_finish(
        &q_scoped,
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
    let mut pairs: Vec<(&str, &str)> = rows
        .iter()
        .map(|r| (r["id(r1)"].as_str().unwrap(), r["id(r2)"].as_str().unwrap()))
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs, vec![("p1", "p2"), ("p2", "p1")]);

    // Unscoped across `col` and `col2`: `(col, p1)` and `(col2, p1)` share the
    // same edge_id `"p1"` but differ by collection, so 3 * 2 = 6 valid trails exist.
    let q_unscoped =
        parse("MATCH (a)-[r1:BUYS]-(b)-[r2:BUYS]-(c) WHERE a = 'alice' RETURN id(r1), id(r2)")
            .unwrap();
    let unscoped_props = PropertyLookup {
        collection: None,
        ..props_for(&sparse, &csr)
    };
    let rows = execute_and_finish(
        &q_unscoped,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props: &unscoped_props,
            overlay: None,
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 6);
}

#[test]
fn ryow_overlay_projects_staged_and_durable_parallel_edges_independently() {
    let (store, _dir) = store_with(&[
        ("col", "alice", "BUYS", "laptop", "p1", 10),
        ("col", "alice", "BUYS", "laptop", "p2", 20),
    ]);
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    let (sparse, _sdir) = make_sparse();

    let mut ov = GraphOverlayDelta::new();
    ov.stage_tombstone_with_id("alice", "BUYS", "laptop", "p2");
    ov.stage_edge_with_id("alice", "BUYS", "laptop", "p3", 1.0);
    let staged: StagedEdgeProperties = HashMap::from([(
        (
            "col".to_string(),
            "alice".to_string(),
            "BUYS".to_string(),
            "laptop".to_string(),
            "p3".to_string(),
        ),
        nodedb_graph::encode_edge_properties(HashMap::from([(
            "price".to_string(),
            Value::Integer(300),
        )]))
        .unwrap(),
    )]);
    let props = PropertyLookup {
        staged_edges: Some(&staged),
        ..props_for(&sparse, &csr)
    };

    let q = parse("MATCH (a)-[r:BUYS]->(b) IN 'col' RETURN id(r), r.price ORDER BY id(r)").unwrap();
    let rows = execute_and_finish(
        &q,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props: &props,
            overlay: Some(&ov),
        },
    )
    .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id(r)"], s("p1"));
    assert_eq!(rows[0]["r.price"], Value::Integer(10));
    assert_eq!(rows[1]["id(r)"], s("p3"));
    assert_eq!(rows[1]["r.price"], Value::Integer(300));
}
