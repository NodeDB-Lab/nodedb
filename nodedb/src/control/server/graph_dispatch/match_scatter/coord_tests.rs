use super::*;
use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::{
    DocumentCut, MatchExecCtx, PropertyLookup, VarLenCaps, execute, finish_match_rows,
};
use crate::engine::sparse::btree::SparseEngine;
use nodedb_types::Value;

fn make_graph(
    edges: &[(&str, &str, &str)],
) -> (CsrIndex, EdgeStore, SparseEngine, tempfile::TempDir) {
    use crate::engine::graph::edge_store::EdgeRef;
    use nodedb_types::TenantId;

    let dir = tempfile::tempdir().unwrap();
    let store = EdgeStore::open(&dir.path().join("edges.redb")).unwrap();
    let sparse = SparseEngine::open(&dir.path().join("sparse.redb")).unwrap();
    let mut order = 0i64;
    for &(src, label, dst) in edges {
        order += 1;
        store
            .put_edge_versioned(
                EdgeRef::new(
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "col",
                    src,
                    label,
                    dst,
                ),
                b"",
                order,
                order,
                i64::MAX,
            )
            .unwrap();
    }
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).unwrap();
    (csr, store, sparse, dir)
}

fn run_scatter_pipeline(edges: &[(&str, &str, &str)], sql: &str) -> Vec<BindingRow> {
    let (csr, store, sparse, _dir) = make_graph(edges);
    let props = PropertyLookup {
        sparse: &sparse,
        csr: &csr,
        database_id: 0,
        tenant_id: 1,
        collection: Some("col"),
        document_cut: DocumentCut::Plain,
        edge_cut: Default::default(),
        staged_edges: None,
        strict_schema: None,
    };
    let query = parse(sql).expect("parse MATCH");
    let outcome = execute(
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
    .expect("execute MATCH");
    let payload = dedup_and_encode(&outcome.rows).expect("dedup_and_encode");
    let merged = decode_rows(&payload).expect("decode_rows");
    finish_match_rows(&query, merged).expect("finish_match_rows")
}

#[test]
fn scatter_dedup_keeps_distinct_matches_with_equal_return_rows() {
    let edges = [
        ("a", "knows", "b"),
        ("a", "knows", "c"),
        ("b", "knows", "d"),
        ("c", "knows", "d"),
        ("d", "knows", "e"),
        ("e", "knows", "f"),
    ];
    let mut dsts: Vec<String> = run_scatter_pipeline(&edges, "MATCH (a)-[:knows]->(b) RETURN b")
        .into_iter()
        .map(|r| {
            assert_eq!(r.len(), 1, "hidden keys must be stripped: {r:?}");
            r["b"].as_str().unwrap().to_string()
        })
        .collect();
    dsts.sort();
    assert_eq!(dsts, vec!["b", "c", "d", "d", "e", "f"]);

    let mut distinct_dsts: Vec<String> =
        run_scatter_pipeline(&edges, "MATCH (a)-[:knows]->(b) RETURN DISTINCT b")
            .into_iter()
            .map(|r| r["b"].as_str().unwrap().to_string())
            .collect();
    distinct_dsts.sort();
    assert_eq!(distinct_dsts, vec!["b", "c", "d", "e", "f"]);

    let limited = run_scatter_pipeline(
        &edges,
        "MATCH (a)-[:knows]->(b) RETURN b ORDER BY b LIMIT 4",
    );
    let limited_dsts: Vec<&str> = limited.iter().map(|r| r["b"].as_str().unwrap()).collect();
    assert_eq!(limited_dsts, vec!["b", "c", "d", "d"]);
}

#[test]
fn scatter_dedup_collapses_duplicate_shard_answer_for_same_match() {
    let edges = [("b", "knows", "d"), ("c", "knows", "d")];
    let (csr, store, sparse, _dir) = make_graph(&edges);
    let props = PropertyLookup {
        sparse: &sparse,
        csr: &csr,
        database_id: 0,
        tenant_id: 1,
        collection: Some("col"),
        document_cut: DocumentCut::Plain,
        edge_cut: Default::default(),
        staged_edges: None,
        strict_schema: None,
    };
    let query = parse("MATCH (a)-[:knows]->(b) RETURN b").expect("parse MATCH");
    let shard_a = execute(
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
    .expect("execute")
    .rows;
    let mut combined = shard_a.clone();
    combined.extend(shard_a);
    let payload = dedup_and_encode(&combined).expect("dedup_and_encode");
    let rows = finish_match_rows(&query, decode_rows(&payload).expect("decode")).unwrap();
    assert_eq!(
        rows.len(),
        2,
        "duplicate shard answers collapse while the two distinct matches survive: {rows:?}"
    );
    assert!(rows.iter().all(|r| r["b"] == Value::String("d".into())));
}

#[test]
fn scatter_dedup_keeps_distinct_anonymous_node_and_untyped_edge_matches() {
    let edges = [("b", "knows", "d"), ("c", "knows", "d")];
    let anon_src = run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b) RETURN b");
    assert_eq!(anon_src.len(), 2, "anonymous src matches: {anon_src:?}");

    let anon_src_unprojected = run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b)");
    assert_eq!(
        anon_src_unprojected.len(),
        2,
        "unprojected anonymous src matches: {anon_src_unprojected:?}"
    );
    assert!(
        anon_src_unprojected.iter().all(|r| r.len() == 1),
        "hidden keys stripped on unprojected anonymous match"
    );

    let anon_distinct = run_scatter_pipeline(&edges, "MATCH ()-[:knows]->(b) RETURN DISTINCT b");
    assert_eq!(anon_distinct.len(), 1);

    let multi_edges = [("a", "knows", "b"), ("a", "likes", "b")];
    let untyped = run_scatter_pipeline(&multi_edges, "MATCH (a)-[]->(b) RETURN a, b");
    assert_eq!(untyped.len(), 2, "distinct edge labels kept: {untyped:?}");

    let untyped_distinct =
        run_scatter_pipeline(&multi_edges, "MATCH (a)-[]->(b) RETURN DISTINCT a, b");
    assert_eq!(untyped_distinct.len(), 1);
}
