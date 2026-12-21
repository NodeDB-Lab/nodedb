use super::*;
use crate::engine::graph::pattern::compiler::parse;
use nodedb_types::Value;

fn row(entries: &[(&str, &str)]) -> BindingRow {
    entries
        .iter()
        .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
        .collect()
}

fn docs() -> PrefetchedDocs {
    let mut docs = PrefetchedDocs::new(Some("g".to_string()));
    for (node, tag, n) in [("a", "t_a", 1), ("b", "t_b", 2), ("c", "t_c", 3)] {
        docs.insert(
            node.to_string(),
            Value::Object(BindingRow::from([
                ("tag".to_string(), Value::String(tag.to_string())),
                ("n".to_string(), Value::Integer(n)),
            ])),
        );
    }
    docs
}

fn bindings() -> Vec<BindingRow> {
    vec![
        row(&[("x", "a"), ("y", "b")]),
        row(&[("x", "b"), ("y", "c")]),
        row(&[("x", "c"), ("y", "z")]),
    ]
}

fn column(rows: &[BindingRow], key: &str) -> Vec<Value> {
    rows.iter()
        .map(|r| r.get(key).cloned().unwrap_or(Value::Null))
        .collect()
}

#[test]
fn the_nodes_to_fetch_are_those_a_property_names() {
    let query = parse("MATCH (x)-[:k]->(y) IN 'g' RETURN x.tag").unwrap();
    let names: Vec<String> = deferred_node_names(&query, &bindings())
        .into_iter()
        .collect();
    assert_eq!(names, vec!["a", "b", "c"], "y is never read, x is");
    let both = parse("MATCH (x)-[:k]->(y) IN 'g' WHERE y.n > 1 RETURN x.tag").unwrap();
    let names: Vec<String> = deferred_node_names(&both, &bindings())
        .into_iter()
        .collect();
    assert_eq!(names, vec!["a", "b", "c", "z"]);
}

#[test]
fn a_property_projection_reads_each_document_and_a_missing_one_as_null() {
    let query = parse("MATCH (x)-[:k]->(y) IN 'g' RETURN x.tag, y.tag").unwrap();
    let rows = finish_deferred_rows(&query, bindings(), &docs()).unwrap();
    assert_eq!(
        column(&rows, "y.tag"),
        vec![
            Value::String("t_b".into()),
            Value::String("t_c".into()),
            Value::Null
        ],
        "node z has no document"
    );
}

#[test]
fn a_property_predicate_keeps_the_rows_whose_document_matches() {
    let query = parse("MATCH (x)-[:k]->(y) IN 'g' WHERE x.n >= 2 RETURN x.tag").unwrap();
    let rows = finish_deferred_rows(&query, bindings(), &docs()).unwrap();
    assert_eq!(
        column(&rows, "x.tag"),
        vec![Value::String("t_b".into()), Value::String("t_c".into())]
    );
}

#[test]
fn order_by_and_limit_apply_to_the_fetched_values() {
    let query = parse("MATCH (x)-[:k]->(y) IN 'g' RETURN x.tag ORDER BY x.n DESC LIMIT 2").unwrap();
    let rows = finish_deferred_rows(&query, bindings(), &docs()).unwrap();
    assert_eq!(
        column(&rows, "x.tag"),
        vec![Value::String("t_c".into()), Value::String("t_b".into())]
    );
}

#[test]
fn distinct_merges_rows_with_equal_projected_values() {
    let mut docs = docs();
    docs.insert(
        "b".to_string(),
        Value::Object(BindingRow::from([(
            "tag".to_string(),
            Value::String("t_a".to_string()),
        )])),
    );
    let query = parse("MATCH (x)-[:k]->(y) IN 'g' RETURN DISTINCT x.tag").unwrap();
    let rows = finish_deferred_rows(&query, bindings(), &docs).unwrap();
    assert_eq!(rows.len(), 2, "x = a and x = b both project t_a");
}

#[test]
fn a_match_that_names_no_collection_is_refused() {
    let query = parse("MATCH (x)-[:k]->(y) RETURN x.tag").unwrap();
    let docs = PrefetchedDocs::new(None);
    let error = finish_deferred_rows(&query, bindings(), &docs).unwrap_err();
    assert!(error.to_string().contains("IN '<collection>'"), "{error}");
}

#[test]
fn a_query_that_reads_no_node_property_has_nothing_deferred() {
    let plain = parse("MATCH (x)-[:k]->(y) IN 'g' RETURN x, y").unwrap();
    assert!(!plain.reads_node_properties());
    let edge = parse("MATCH (x)-[r:k]->(y) IN 'g' RETURN r.since").unwrap();
    assert!(
        !edge.reads_node_properties(),
        "a relationship property is local"
    );
    let node = parse("MATCH (x)-[:k]->(y) IN 'g' WHERE x.n > 1").unwrap();
    assert!(node.reads_node_properties());
}
