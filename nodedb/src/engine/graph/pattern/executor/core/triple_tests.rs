// SPDX-License-Identifier: BUSL-1.1

use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::core::{MatchExecCtx, execute, rows_to_msgpack};
use crate::engine::graph::pattern::executor::expansion;
use crate::engine::graph::pattern::executor::predicates::PropertyLookup;
use crate::engine::graph::pattern::executor::types::BindingRow;
use crate::engine::sparse::btree::SparseEngine;
use nodedb_types::Value;

pub(crate) fn make_sparse() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let sparse = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    (sparse, dir)
}

pub(crate) fn props_for<'a>(sparse: &'a SparseEngine, csr: &'a CsrIndex) -> PropertyLookup<'a> {
    PropertyLookup {
        sparse,
        csr,
        database_id: 0,
        tenant_id: 1,
        collection: Some("col"),
        document_cut: Default::default(),
        edge_cut: Default::default(),
        staged_edges: None,
        strict_schema: None,
    }
}

pub(crate) fn s(text: &str) -> Value {
    Value::String(text.to_string())
}

pub(crate) fn make_csr(edges: &[(&str, &str, &str)]) -> (CsrIndex, EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("graph.redb")).unwrap();

    use crate::engine::graph::edge_store::EdgeRef;
    use nodedb_types::{DatabaseId, TenantId};
    const DB: DatabaseId = DatabaseId::DEFAULT;
    const T: TenantId = TenantId::new(1);
    let mut ord = 0i64;
    for &(src, label, dst) in edges {
        ord += 1;
        store
            .put_edge_versioned(
                EdgeRef::new(DB, T, "col", src, label, dst),
                b"",
                ord,
                ord,
                i64::MAX,
            )
            .unwrap();
    }
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    (csr, store, dir)
}

pub(crate) fn put_node_doc(
    sparse: &SparseEngine,
    surrogate: nodedb_types::Surrogate,
    doc: nodedb_types::Value,
) {
    use nodedb_types::StorageKey;
    let bytes = nodedb_types::value_to_msgpack(&doc).unwrap();
    sparse
        .put(
            0,
            1,
            "col",
            &StorageKey::for_surrogate(surrogate),
            &bytes,
            1,
        )
        .unwrap();
}

fn make_social_graph() -> (CsrIndex, EdgeStore, tempfile::TempDir) {
    make_csr(&[
        ("alice", "KNOWS", "bob"),
        ("bob", "KNOWS", "carol"),
        ("carol", "KNOWS", "dave"),
        ("alice", "LIKES", "carol"),
        ("bob", "BLOCKED", "dave"),
    ])
}

#[test]
fn execute_simple_one_hop() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse("MATCH (a)-[:KNOWS]->(b) WHERE a = 'alice' RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("alice"));
    assert_eq!(rows[0]["b"], s("bob"));
}

#[test]
fn execute_two_hops() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        parse("MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE a = 'alice' RETURN a, b, c").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["c"], s("carol"));
}

#[test]
fn execute_optional_match() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse(
        "MATCH (a)-[:KNOWS]->(b) OPTIONAL MATCH (b)-[:LIKES]->(c) WHERE a = 'alice' RETURN a, b, c",
    )
    .unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["c"], Value::Null);
}

#[test]
fn execute_anti_join() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        parse("MATCH (a)-[:KNOWS]->(b) WHERE NOT EXISTS { MATCH (a)-[:BLOCKED]->(b) } RETURN a, b")
            .unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 3);
}

#[test]
fn execute_with_limit() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse("MATCH (a)-[:KNOWS]->(b) RETURN a, b LIMIT 2").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 2);
}

#[test]
fn execute_empty_result() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse("MATCH (a)-[:NONEXISTENT]->(b) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert!(rows.is_empty());
}

#[test]
fn execute_with_node_labels() {
    let (mut csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();

    csr.add_node_label("alice", "Person").unwrap();
    csr.add_node_label("bob", "Person").unwrap();
    csr.add_node_label("carol", "Person").unwrap();
    csr.add_node_label("dave", "Bot").unwrap();

    let props = props_for(&sparse, &csr);

    let query = parse("MATCH (a)-[:KNOWS]->(b) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 3);

    let query = parse("MATCH (a:Person)-[:KNOWS]->(b) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 3);

    let query = parse("MATCH (a)-[:KNOWS]->(b:Bot) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("carol"));
    assert_eq!(rows[0]["b"], s("dave"));

    let query = parse("MATCH (a:Person)-[:KNOWS]->(b:Bot) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("carol"));

    let query = parse("MATCH (a:Bot)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;
    assert!(rows.is_empty());
}

#[test]
fn rows_to_msgpack_format() {
    let mut row = BindingRow::new();
    row.insert("a".into(), s("alice"));
    row.insert("b".into(), s("bob"));
    let msgpack = rows_to_msgpack(std::slice::from_ref(&row)).unwrap();
    let decoded: Vec<Value> = zerompk::from_msgpack(&msgpack).unwrap();
    assert_eq!(decoded, vec![Value::Object(row)]);
}

#[test]
fn match_frontier_bitmap_excludes_non_member_anchors() {
    use nodedb_types::{Surrogate, SurrogateBitmap};

    let (mut csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", Surrogate::new(1));
    csr.set_node_surrogate("col", "bob", Surrogate::new(2));
    csr.set_node_surrogate("col", "carol", Surrogate::new(3));
    csr.set_node_surrogate("col", "dave", Surrogate::new(4));
    let props = props_for(&sparse, &csr);

    let bm = SurrogateBitmap::from_iter([Surrogate::new(1)]);

    let query = parse("MATCH (a)-[:KNOWS]->(b) RETURN a, b").unwrap();
    let rows = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: Some(&bm),
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap()
    .rows;

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a"], s("alice"));
    assert_eq!(rows[0]["b"], s("bob"));
}

#[test]
fn frontier_emitted_when_source_has_zero_out_degree() {
    let (csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        parse("MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) WHERE a = 'alice' RETURN a, b, c").unwrap();
    let is_remote: &dyn Fn(&str) -> bool = &|name| name == "bob";
    let outcome = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: Some(is_remote),
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert!(outcome.rows.is_empty());
    assert_eq!(outcome.unresolved_frontier.len(), 1);
    let entry = &outcome.unresolved_frontier[0];
    assert_eq!(entry.node_name, "bob");
    assert_eq!(entry.triple_idx, 1);
    assert_eq!(
        entry.partial_row.get("a").and_then(Value::as_str),
        Some("alice")
    );
    assert_eq!(
        entry.partial_row.get("b").and_then(Value::as_str),
        Some("bob")
    );
}

#[test]
fn no_frontier_when_source_has_edges_but_label_does_not_match() {
    let (csr, store, _dir) = make_csr(&[("alice", "LIKES", "bob")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse("MATCH (a)-[:KNOWS]->(b) WHERE a = 'alice' RETURN a, b").unwrap();
    let is_remote: &dyn Fn(&str) -> bool = &|_| true;
    let outcome = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: Some(is_remote),
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert!(outcome.rows.is_empty());
    assert!(outcome.unresolved_frontier.is_empty());
}

#[test]
fn no_frontier_for_fully_local_expansion() {
    let (csr, store, _dir) = make_social_graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query = parse("MATCH (a)-[:KNOWS]->(b) WHERE a = 'alice' RETURN a, b").unwrap();
    let outcome = execute(
        &query,
        MatchExecCtx {
            csr: &csr,
            edge_store: &store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: expansion::VarLenCaps::default(),
            props: &props,
            overlay: None,
        },
    )
    .unwrap();

    assert_eq!(outcome.rows.len(), 1);
    assert_eq!(outcome.rows[0]["b"], s("bob"));
    assert!(outcome.unresolved_frontier.is_empty());
}
