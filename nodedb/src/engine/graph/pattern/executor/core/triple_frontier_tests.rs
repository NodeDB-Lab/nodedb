// SPDX-License-Identifier: BUSL-1.1

use crate::engine::graph::pattern::compiler::parse;
use crate::engine::graph::pattern::executor::core::MatchExecCtx;
use crate::engine::graph::pattern::executor::core::triple::tests::{
    make_csr, make_sparse, props_for, s,
};
use crate::engine::graph::pattern::executor::expansion;
use crate::engine::graph::pattern::executor::late_tail::execute_and_finish;
use crate::engine::graph::pattern::executor::predicates::PropertyLookup;
use nodedb_types::Value;

#[test]
fn strict_schema_node_properties_project_and_filter() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
        ColumnDef::nullable("age", ColumnType::Int64),
    ])
    .expect("strict schema");
    let encoder = nodedb_strict::TupleEncoder::new(&schema);

    let (mut csr, store, _dir) = make_csr(&[("alice", "KNOWS", "bob"), ("carol", "KNOWS", "dave")]);
    let (sparse, _sdir) = make_sparse();
    for (id, node_name, display_name, age) in
        [(1u32, "alice", "Alice", 30i64), (2, "carol", "Carol", 19)]
    {
        let surrogate = nodedb_types::Surrogate::new(id);
        csr.set_node_surrogate("col", node_name, surrogate);
        let tuple = encoder
            .encode(&[
                Value::String(node_name.into()),
                Value::String(display_name.into()),
                Value::Integer(age),
            ])
            .expect("encode binary tuple");
        sparse
            .put(
                0,
                1,
                "col",
                &nodedb_types::StorageKey::for_surrogate(surrogate),
                &tuple,
                1,
            )
            .expect("put binary tuple");
    }

    let props = PropertyLookup {
        strict_schema: Some(&schema),
        ..props_for(&sparse, &csr)
    };
    let query =
        parse("MATCH (a)-[:KNOWS]->(b) IN 'col' WHERE a.age >= 25 RETURN a.name, a.age").unwrap();
    let rows = execute_and_finish(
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

    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["a.name"], s("Alice"));
    assert_eq!(rows[0]["a.age"], Value::Integer(30));
}

#[test]
fn frontier_triple_idx_and_partial_row_for_multi_hop() {
    let (csr, store, _dir) = make_csr(&[("root", "EDGE", "mid")]);
    let (sparse, _sdir) = make_sparse();
    let props = props_for(&sparse, &csr);
    let query =
        parse("MATCH (x)-[:EDGE]->(y)-[:EDGE]->(z) WHERE x = 'root' RETURN x, y, z").unwrap();
    let is_remote: &dyn Fn(&str) -> bool = &|name| name == "mid";
    let outcome = crate::engine::graph::pattern::executor::core::execute(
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
    assert_eq!(entry.node_name, "mid");
    assert_eq!(entry.triple_idx, 1);
    assert_eq!(
        entry.partial_row.get("x").and_then(Value::as_str),
        Some("root")
    );
    assert_eq!(
        entry.partial_row.get("y").and_then(Value::as_str),
        Some("mid")
    );
}
