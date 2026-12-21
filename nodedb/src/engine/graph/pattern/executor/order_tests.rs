use super::*;
use crate::engine::graph::pattern::compiler::parse;

fn row(name: &str, key: Value) -> BindingRow {
    let mut row = BindingRow::from([("b".to_string(), Value::String(name.into()))]);
    attach_order_keys(&mut row, vec![key]);
    row
}

fn names(rows: &[BindingRow]) -> Vec<&str> {
    rows.iter().filter_map(|r| r["b"].as_str()).collect()
}

fn decimal(text: &str) -> Value {
    Value::Decimal(text.parse().expect("decimal"))
}

/// Rows merged from several cores order by their typed keys: an integer,
/// a float and a decimal compare by value. NULL sorts last ascending and
/// first descending. OFFSET and LIMIT cut the merged order, and no hidden
/// key survives.
#[test]
fn the_merged_rows_order_by_typed_keys_with_sql_null_placement() {
    let merged = || {
        vec![
            row("ten", Value::Integer(10)),
            row("null", Value::Null),
            row("twelve-fifty", decimal("12.50")),
            row("two", Value::Float(2.0)),
        ]
    };
    let asc = parse("MATCH (a)-[:L]->(b) RETURN b ORDER BY x").unwrap();
    let rows = finish_match_rows(&asc, merged()).unwrap();
    assert_eq!(names(&rows), vec!["two", "ten", "twelve-fifty", "null"]);
    assert!(rows.iter().all(|r| r.len() == 1), "hidden keys stripped");

    let desc = parse("MATCH (a)-[:L]->(b) RETURN b ORDER BY x DESC LIMIT 2 OFFSET 1").unwrap();
    let rows = finish_match_rows(&desc, merged()).unwrap();
    assert_eq!(names(&rows), vec!["twelve-fifty", "ten"]);
}

/// A core keeps its first OFFSET + LIMIT rows, so the merge still holds
/// every row of the global window.
#[test]
fn a_core_keeps_its_first_offset_plus_limit_rows() {
    let query = parse("MATCH (a)-[:L]->(b) RETURN b ORDER BY x LIMIT 1 OFFSET 1").unwrap();
    let mut rows = vec![
        row("c", Value::Integer(3)),
        row("a", Value::Integer(1)),
        row("b", Value::Integer(2)),
    ];
    push_down(&query, &mut rows);
    assert_eq!(names(&rows), vec!["a", "b"]);
}

/// Without ORDER BY, LIMIT still caps the merged rows.
#[test]
fn limit_without_order_by_caps_the_merged_rows() {
    let query = parse("MATCH (a)-[:L]->(b) RETURN b LIMIT 2").unwrap();
    let merged: Vec<BindingRow> = ["a", "b", "c", "d"]
        .iter()
        .map(|n| BindingRow::from([("b".to_string(), Value::String((*n).into()))]))
        .collect();
    assert_eq!(finish_match_rows(&query, merged).unwrap().len(), 2);
}

/// DISTINCT compares the visible columns only.
#[test]
fn distinct_ignores_hidden_keys() {
    let query = parse("MATCH (a)-[:L]->(b) RETURN DISTINCT b").unwrap();
    let rows = vec![row("x", Value::Integer(1)), row("x", Value::Integer(2))];
    assert_eq!(finish_match_rows(&query, rows).unwrap().len(), 1);
}

/// Two cores, each holding part of `alice`'s edges. Each core's rows go
/// through the executor (with its per-core window), and the coordinator
/// merges them: ORDER BY an unprojected relationship property, NULL first
/// for DESC, last for ASC, and LIMIT holds over the merge.
#[test]
fn order_by_and_limit_hold_over_rows_merged_from_two_cores() {
    use std::collections::HashMap;

    use super::super::core::triple::tests::{make_sparse, props_for};
    use super::super::edge_props::tests::{graph_with, run};

    let priced = |p: Value| HashMap::from([("price".to_string(), p)]);
    let core_a = graph_with(vec![
        ("bob", priced(decimal("12.50"))),
        ("carol", priced(Value::Integer(3))),
    ]);
    let core_b = graph_with(vec![
        ("dave", HashMap::new()),
        ("erin", priced(Value::Float(20.0))),
    ]);
    let (sparse, _sdir) = make_sparse();
    let merged = |text: &str| {
        let query = parse(text).unwrap();
        let mut rows = Vec::new();
        for (csr, store, _dir) in [&core_a, &core_b] {
            let props = props_for(&sparse, csr);
            rows.extend(run(text, csr, store, &props));
        }
        finish_match_rows(&query, rows).unwrap()
    };

    let desc = merged("MATCH (a)-[r:KNOWS]->(b) RETURN b ORDER BY r.price DESC LIMIT 2");
    assert_eq!(names(&desc), vec!["dave", "erin"], "NULL first for DESC");
    assert!(
        desc.iter().all(|r| r.len() == 1),
        "the order key is not projected"
    );

    let asc = merged("MATCH (a)-[r:KNOWS]->(b) RETURN b ORDER BY r.price LIMIT 3");
    assert_eq!(
        names(&asc),
        vec!["carol", "bob", "erin"],
        "typed order, NULL last"
    );

    let offset = merged("MATCH (a)-[r:KNOWS]->(b) RETURN b ORDER BY r.price OFFSET 3");
    assert_eq!(names(&offset), vec!["dave"]);

    let capped = merged("MATCH (a)-[r:KNOWS]->(b) RETURN b LIMIT 3");
    assert_eq!(
        capped.len(),
        3,
        "LIMIT without ORDER BY caps the merged rows"
    );
}

/// ORDER BY a node property orders by its typed value, through a RETURN
/// alias.
#[test]
fn order_by_a_typed_node_property_through_an_alias() {
    use super::super::core::triple::tests::{make_sparse, props_for};
    use super::super::edge_props::tests::{graph_with, run};

    let (mut csr, store, _dir) = graph_with(vec![
        ("bob", Default::default()),
        ("carol", Default::default()),
    ]);
    let (sparse, _sdir) = make_sparse();
    for (node, surrogate, rank) in [("bob", 7, decimal("2.5")), ("carol", 8, Value::Integer(1))] {
        let surrogate = nodedb_types::Surrogate::new(surrogate);
        csr.set_node_surrogate("col", node, surrogate);
        let body =
            zerompk::to_msgpack_vec(&Value::Object([("rank".to_string(), rank)].into())).unwrap();
        sparse
            .put(
                0,
                1,
                "col",
                &nodedb_types::StorageKey::for_surrogate(surrogate),
                &body,
                1,
            )
            .unwrap();
    }
    let props = props_for(&sparse, &csr);
    let text = "MATCH (a)-[:KNOWS]->(b) IN 'col' RETURN b, b.rank AS rank ORDER BY rank DESC";
    let rows = run(text, &csr, &store, &props);
    assert_eq!(names(&rows), vec!["bob", "carol"]);
    assert_eq!(rows[0]["rank"], decimal("2.5"));
}

/// Two matches whose projected columns are equal (here both `b.missing`
/// are NULL) stay two rows after coordinator `row_fingerprint` dedup when
/// `DISTINCT` is absent, are bounded by `LIMIT`, and collapse to one row
/// under `DISTINCT`. Hidden match keys are stripped on exit.
#[test]
fn projected_non_distinct_rows_with_equal_values_survive_coordinator_dedup() {
    use super::super::core::triple::tests::{make_sparse, props_for};
    use super::super::edge_props::tests::graph_with;
    use super::super::late_tail::finish_deferred_rows;
    use super::super::properties::PrefetchedDocs;
    use super::super::row::row_fingerprint;
    use super::super::{MatchExecCtx, VarLenCaps};

    let core_a = graph_with(vec![("bob", Default::default())]);
    let core_b = graph_with(vec![("carol", Default::default())]);
    let (sparse, _sdir) = make_sparse();

    let coord_finish = |text: &str| {
        let query = parse(text).unwrap();
        let mut merged = Vec::new();
        for (csr, store, _dir) in [&core_a, &core_b] {
            let props = props_for(&sparse, csr);
            let out = super::super::execute(
                &query,
                MatchExecCtx {
                    csr,
                    edge_store: store,
                    frontier_bitmap: None,
                    is_remote_node: None,
                    varlen_caps: VarLenCaps::default(),
                    props: &props,
                    overlay: None,
                },
            )
            .unwrap();
            merged.extend(out.rows);
        }
        let mut seen = HashSet::new();
        let deduped: Vec<BindingRow> = merged
            .into_iter()
            .filter(|r| seen.insert(row_fingerprint(r).unwrap()))
            .collect();
        let docs = PrefetchedDocs::new(Some("col".into()));
        finish_deferred_rows(&query, deduped, &docs).unwrap()
    };

    let all = coord_finish("MATCH (a)-[:KNOWS]->(b) IN 'col' RETURN b.missing");
    assert_eq!(all.len(), 2, "equal projected NULLs stay one row per match");
    assert!(
        all.iter()
            .all(|r| r.len() == 1 && r.get("b.missing") == Some(&Value::Null)),
        "hidden keys stripped: {all:?}"
    );

    let limited = coord_finish("MATCH (a)-[:KNOWS]->(b) IN 'col' RETURN b.missing LIMIT 1");
    assert_eq!(limited.len(), 1, "LIMIT caps the merged projected rows");

    let distinct = coord_finish("MATCH (a)-[:KNOWS]->(b) IN 'col' RETURN DISTINCT b.missing");
    assert_eq!(
        distinct.len(),
        1,
        "DISTINCT collapses equal projected rows across cores"
    );
}
