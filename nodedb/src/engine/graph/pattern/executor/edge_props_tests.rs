// SPDX-License-Identifier: BUSL-1.1

use std::collections::HashMap;

use nodedb_types::{DatabaseId, NdbDateTime, TenantId, Value};

use super::core::MatchExecCtx;
use super::core::triple::tests::{make_sparse, props_for, s};
use super::edge_props::StagedEdgeProperties;
use super::expansion::VarLenCaps;
use super::predicates::PropertyLookup;
use super::types::BindingRow;
use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};
use crate::engine::graph::pattern::compiler::parse;

fn price(text: &str) -> Value {
    Value::Decimal(text.parse().expect("decimal"))
}

fn typed() -> HashMap<String, Value> {
    HashMap::from([
        ("price".to_string(), price("12.50")),
        (
            "id".to_string(),
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            "at".to_string(),
            Value::DateTime(NdbDateTime::from_micros(1_700_000_000_000_000)),
        ),
        ("blob".to_string(), Value::Bytes(vec![0, 1, 255])),
    ])
}

fn graph() -> (CsrIndex, EdgeStore, tempfile::TempDir) {
    graph_with(vec![
        ("bob", typed()),
        (
            "carol",
            HashMap::from([("price".to_string(), Value::Integer(3))]),
        ),
    ])
}

pub(in crate::engine::graph::pattern::executor) fn graph_with(
    edges: Vec<(&str, HashMap<String, Value>)>,
) -> (CsrIndex, EdgeStore, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open edge store");
    for (ord, (dst, fields)) in (1i64..).zip(edges) {
        let image = nodedb_graph::encode_edge_properties(fields).expect("encode");
        store
            .put_edge_versioned(
                EdgeRef::new(
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "col",
                    "alice",
                    "KNOWS",
                    dst,
                ),
                &image,
                ord,
                ord,
                i64::MAX,
            )
            .expect("put edge");
    }
    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).expect("csr");
    (csr, store, dir)
}

pub(in crate::engine::graph::pattern::executor) fn run(
    text: &str,
    csr: &CsrIndex,
    store: &EdgeStore,
    props: &PropertyLookup<'_>,
) -> Vec<BindingRow> {
    let query = parse(text).expect("parse");
    super::late_tail::execute_and_finish(
        &query,
        MatchExecCtx {
            csr,
            edge_store: store,
            frontier_bitmap: None,
            is_remote_node: None,
            varlen_caps: VarLenCaps::default(),
            props,
            overlay: None,
        },
    )
    .expect("execute")
}

fn by_b(mut rows: Vec<BindingRow>) -> Vec<BindingRow> {
    rows.sort_by(|x, y| x["b"].as_str().cmp(&y["b"].as_str()));
    rows
}

#[test]
fn relationship_properties_project_exactly_typed() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let rows = by_b(run(
        "MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE a = 'alice' \
         RETURN b, r.price, r.id, r.at, r.blob, r.missing",
        &csr,
        &store,
        &props,
    ));
    assert_eq!(rows.len(), 2);
    let expected = typed();
    assert_eq!(rows[0]["b"], s("bob"));
    for field in ["price", "id", "at", "blob"] {
        assert_eq!(rows[0][&format!("r.{field}")], expected[field], "r.{field}");
    }
    let Value::Decimal(d) = &rows[0]["r.price"] else {
        panic!("r.price is a Decimal");
    };
    assert_eq!(d.to_string(), "12.50", "the scale survives");
    assert_eq!(rows[0]["r.missing"], Value::Null);
    assert_eq!(rows[1]["r.price"], Value::Integer(3));
}

#[test]
fn a_where_on_a_relationship_property_compares_typed_values() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    for predicate in ["r.price > 12", "r.price = 12.50", "r.price >= 12.5"] {
        let rows = run(
            &format!("MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE {predicate} RETURN b"),
            &csr,
            &store,
            &props,
        );
        assert_eq!(rows.len(), 1, "{predicate}");
        assert_eq!(rows[0]["b"], s("bob"), "{predicate}");
    }
    let none = run(
        "MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE r.price > 13 RETURN b",
        &csr,
        &store,
        &props,
    );
    assert!(none.is_empty());
}

#[test]
fn an_incoming_crossing_reads_the_physical_edge() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    for pattern in ["(b)<-[r:KNOWS]-(a)", "(b)-[r:KNOWS]-(a)"] {
        let rows = run(
            &format!("MATCH {pattern} IN 'col' WHERE b = 'bob' RETURN a, r.price"),
            &csr,
            &store,
            &props,
        );
        assert_eq!(rows.len(), 1, "{pattern}");
        assert_eq!(rows[0]["a"], s("alice"), "{pattern}");
        assert_eq!(rows[0]["r.price"], price("12.50"), "{pattern}");
    }
}

#[test]
fn an_unprojected_row_carries_no_captured_properties() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let rows = run(
        "MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE r.price > 12",
        &csr,
        &store,
        &props,
    );
    assert_eq!(rows.len(), 1);
    let mut keys: Vec<&str> = rows[0].keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["a", "b", "r"]);
    assert_eq!(rows[0]["r"], s("alice|KNOWS|bob"));
}

#[test]
fn a_staged_put_replaces_the_stored_properties() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let staged: StagedEdgeProperties = HashMap::from([(
        (
            "col".to_string(),
            "alice".to_string(),
            "KNOWS".to_string(),
            "bob".to_string(),
            String::new(),
        ),
        nodedb_graph::encode_edge_properties(HashMap::from([(
            "price".to_string(),
            price("99.00"),
        )]))
        .expect("encode"),
    )]);
    let props = PropertyLookup {
        staged_edges: Some(&staged),
        ..props_for(&sparse, &csr)
    };
    let rows = run(
        "MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE b = 'bob' RETURN r.price",
        &csr,
        &store,
        &props,
    );
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["r.price"], price("99.00"));
}

#[test]
fn parallel_edges_carry_distinct_ids_properties_and_bitemporal_versions() {
    use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};

    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("open edge store");
    let put = |eid: &str, price_val: i64, when_val: &str, ord: i64, vf: i64, vu: i64| {
        let fields = HashMap::from([
            ("price".to_string(), Value::Integer(price_val)),
            ("when".to_string(), Value::String(when_val.to_string())),
        ]);
        let image = nodedb_graph::encode_edge_properties(fields).expect("encode");
        store
            .put_edge_versioned(
                EdgeRef::new(
                    DatabaseId::DEFAULT,
                    TenantId::new(1),
                    "col",
                    "alice",
                    "BUYS",
                    "laptop",
                )
                .with_id(eid),
                &image,
                ord,
                vf,
                vu,
            )
            .expect("put edge");
    };
    put("p1", 100, "jan", 10, 100, 500);
    put("p1", 150, "mar", 20, 100, 500);
    put("p2", 250, "feb", 15, 200, 400);

    let csr = crate::engine::graph::csr::rebuild::rebuild_from_store(&store).expect("csr");
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);

    let mut rows = run(
        "MATCH (a)-[r:BUYS]->(b) IN 'col' RETURN id(r), r.when, r.price ORDER BY id(r)",
        &csr,
        &store,
        &props,
    );
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["id(r)"], s("p1"));
    assert_eq!(rows[0]["r.when"], s("mar"));
    assert_eq!(rows[0]["r.price"], Value::Integer(150));
    assert_eq!(rows[1]["id(r)"], s("p2"));
    assert_eq!(rows[1]["r.when"], s("feb"));
    assert_eq!(rows[1]["r.price"], Value::Integer(250));

    // Staged update overrides ONLY p1 while leaving p2's stored properties intact.
    let staged: StagedEdgeProperties = HashMap::from([(
        (
            "col".to_string(),
            "alice".to_string(),
            "BUYS".to_string(),
            "laptop".to_string(),
            "p1".to_string(),
        ),
        nodedb_graph::encode_edge_properties(HashMap::from([
            ("price".to_string(), Value::Integer(999)),
            ("when".to_string(), Value::String("staged".into())),
        ]))
        .expect("encode"),
    )]);
    let staged_props = PropertyLookup {
        staged_edges: Some(&staged),
        ..props_for(&sparse, &csr)
    };
    rows = run(
        "MATCH (a)-[r:BUYS]->(b) IN 'col' RETURN id(r), r.when, r.price ORDER BY id(r)",
        &csr,
        &store,
        &staged_props,
    );
    assert_eq!(rows[0]["id(r)"], s("p1"));
    assert_eq!(rows[0]["r.price"], Value::Integer(999));
    assert_eq!(rows[1]["id(r)"], s("p2"));
    assert_eq!(rows[1]["r.price"], Value::Integer(250));

    // Independent bitemporal version chain resolution: AS OF SYSTEM TIME 12 finds p1@100 and excludes p2@15.
    let mut cache = crate::engine::graph::csr::historical_cache::HistoricalCsrCache::default();
    let built_12 = cache
        .get_or_build(
            crate::engine::graph::csr::HistoricalCsrKey {
                db: DatabaseId::DEFAULT,
                tid: TenantId::new(1),
                collection: Some("col".into()),
                cutoff_ordinal: 12,
                valid_at_ms: None,
            },
            crate::engine::graph::csr::HistoricalCsrSource {
                store: &store,
                governor: &crate::data::executor::core_loop::test_governor(),
                applied_ordinal: 20,
                max_entries: 4,
            },
        )
        .expect("historical csr");
    let props_12 = PropertyLookup {
        edge_cut: GraphReadScope {
            system: GraphSystemCut::AtOrdinal(12),
            valid_at_ms: None,
            cut_marker: 0,
        },
        ..props_for(&sparse, built_12)
    };
    let at_12 = run(
        "MATCH (a)-[r:BUYS]->(b) IN 'col' RETURN id(r), r.price ORDER BY id(r)",
        built_12,
        &store,
        &props_12,
    );
    assert_eq!(at_12.len(), 1);
    assert_eq!(at_12[0]["id(r)"], s("p1"));
    assert_eq!(at_12[0]["r.price"], Value::Integer(100));
}

#[test]
fn a_relationship_property_reads_without_a_collection_clause() {
    let (csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    let props = PropertyLookup {
        collection: None,
        ..props_for(&sparse, &csr)
    };
    let rows = by_b(run(
        "MATCH (a)-[r:KNOWS]->(b) WHERE r.price > 1 RETURN b, r.price",
        &csr,
        &store,
        &props,
    ));
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["r.price"], price("12.50"));
    assert_eq!(rows[1]["r.price"], Value::Integer(3));
}

#[test]
fn node_properties_project_exactly_typed() {
    let (mut csr, store, _dir) = graph();
    let (sparse, _sdir) = make_sparse();
    csr.set_node_surrogate("col", "alice", nodedb_types::Surrogate::new(1));
    let body = zerompk::to_msgpack_vec(&Value::Object(typed())).expect("encode body");
    sparse
        .put(
            0,
            1,
            "col",
            &nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(1)),
            &body,
            1,
        )
        .expect("put document");
    let props = props_for(&sparse, &csr);
    let rows = run(
        "MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.price > 12 RETURN a.price, a.id, a.blob",
        &csr,
        &store,
        &props,
    );
    assert_eq!(rows.len(), 2, "alice reaches bob and carol");
    let expected = typed();
    for row in &rows {
        assert_eq!(row["a.price"], expected["price"]);
        assert_eq!(row["a.id"], expected["id"]);
        assert_eq!(row["a.blob"], expected["blob"]);
    }
}
