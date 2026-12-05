// SPDX-License-Identifier: BUSL-1.1

use super::super::ast::*;
use super::bindings;
use super::parse;

#[test]
fn parse_simple_match() {
    let q = parse("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a, b").unwrap();
    assert_eq!(q.clauses.len(), 1);
    assert!(!q.clauses[0].optional);
    assert_eq!(q.clauses[0].patterns.len(), 1);

    let triple = &q.clauses[0].patterns[0].triples[0];
    assert_eq!(triple.src.name.as_deref(), Some("a"));
    assert_eq!(triple.src.label.as_deref(), Some("Person"));
    assert_eq!(triple.edge.edge_type.as_deref(), Some("KNOWS"));
    assert_eq!(triple.edge.direction, EdgeDirection::Right);
    assert_eq!(triple.dst.name.as_deref(), Some("b"));
    assert_eq!(triple.dst.label.as_deref(), Some("Person"));

    assert_eq!(q.return_columns.len(), 2);
    assert_eq!(q.return_columns[0].expr, "a");
}

#[test]
fn parse_multi_hop() {
    let q = parse("MATCH (a)-[:KNOWS]->(b)-[:KNOWS]->(c) RETURN a, c").unwrap();
    assert_eq!(q.clauses[0].patterns[0].triples.len(), 2);
}

#[test]
fn parse_variable_length_path() {
    let q = parse("MATCH (a)-[:KNOWS*1..3]->(b) RETURN a, b").unwrap();
    let edge = &q.clauses[0].patterns[0].triples[0].edge;
    assert_eq!(edge.min_hops, 1);
    assert_eq!(edge.max_hops, 3);
    assert!(edge.is_variable_length());
}

#[test]
fn optional_match_after_unicode_binding_preserves_original_offsets() {
    let q = parse("MATCH (ﬀﬀ:Person)-[:KNOWS]->(b) OPTIONAL MATCH (b)-[:LIKES]->(c) RETURN b, c")
        .expect("graph pattern should parse");
    assert_eq!(q.clauses.len(), 2);
    assert!(q.clauses[1].optional);
}

#[test]
fn in_and_predicates_after_unicode_binding_preserve_original_offsets() {
    let q = parse(
        "MATCH (ﬀﬀ:Person)-[:KNOWS]->(b) IN 'people' \
         WHERE ﬀﬀ.name = 'a' AND ﬀﬀ.age > 1 RETURN ﬀﬀ",
    )
    .expect("graph IN and WHERE predicates should parse");
    assert_eq!(q.collection.as_deref(), Some("people"));
    assert_eq!(q.where_predicates.len(), 2);
    assert_eq!(q.return_columns.len(), 1);
    assert_eq!(q.return_columns[0].expr, "ﬀﬀ");
}

#[test]
fn return_alias_after_unicode_expression_preserves_original_offsets() {
    let q = parse("MATCH (a:Person)-[:KNOWS]->(b) RETURN ﬀﬀ AS alias")
        .expect("graph RETURN alias should parse");
    assert_eq!(q.return_columns.len(), 1);
    assert_eq!(q.return_columns[0].expr, "ﬀﬀ");
    assert_eq!(q.return_columns[0].alias.as_deref(), Some("alias"));
}

#[test]
fn parse_optional_match() {
    let q = parse("MATCH (a:Person)-[:KNOWS]->(b) OPTIONAL MATCH (a)-[:LIKES]->(c) RETURN a, b, c")
        .unwrap();
    assert_eq!(q.clauses.len(), 2);
    assert!(!q.clauses[0].optional);
    assert!(q.clauses[1].optional);
}

#[test]
fn parse_where_equals() {
    let q = parse("MATCH (a:Person)-[:KNOWS]->(b) WHERE a.name = 'Alice' RETURN b").unwrap();
    assert_eq!(q.where_predicates.len(), 1);
    match &q.where_predicates[0] {
        WherePredicate::Equals {
            binding,
            field,
            value,
        } => {
            assert_eq!(binding, "a");
            assert_eq!(field, "name");
            assert_eq!(value, "Alice");
        }
        _ => panic!("expected Equals predicate"),
    }
}

#[test]
fn parse_where_comparison() {
    let q = parse("MATCH (a)-[:HAS]->(b) WHERE a.age > 25 RETURN a").unwrap();
    match &q.where_predicates[0] {
        WherePredicate::Comparison { op, value, .. } => {
            assert_eq!(*op, ComparisonOp::Gt);
            assert_eq!(value, "25");
        }
        _ => panic!("expected Comparison predicate"),
    }
}

#[test]
fn parse_where_id_predicate() {
    let q = parse("MATCH (a)-[r:BUYS]->(b) WHERE id(r) = 'purchase-001' RETURN id(r), r.price")
        .unwrap();
    assert!(!q.reads_node_properties());
    assert_eq!(q.where_predicates.len(), 1);
    assert!(matches!(
        &q.where_predicates[0],
        WherePredicate::Id {
            binding,
            op: ComparisonOp::Eq,
            value,
            rhs_is_id: false,
        } if binding == "r" && value == "purchase-001"
    ));
    let edge_edge =
        parse("MATCH (a)-[r1:BUYS]->(b)-[r2:BUYS]->(c) WHERE id(r1) <> id(r2) RETURN id(r1)")
            .unwrap();
    assert_eq!(edge_edge.where_predicates.len(), 1);
    assert!(matches!(
        &edge_edge.where_predicates[0],
        WherePredicate::Id {
            binding,
            op: ComparisonOp::Neq,
            value,
            rhs_is_id: true,
        } if binding == "r1" && value == "r2"
    ));
}

#[test]
fn parse_where_not_exists() {
    let q =
        parse("MATCH (a)-[:KNOWS]->(b) WHERE NOT EXISTS { MATCH (a)-[:BLOCKED]->(b) } RETURN a, b")
            .unwrap();
    assert_eq!(q.where_predicates.len(), 1);
    match &q.where_predicates[0] {
        WherePredicate::NotExists { sub_pattern } => {
            assert_eq!(
                sub_pattern.patterns[0].triples[0].edge.edge_type.as_deref(),
                Some("BLOCKED")
            );
        }
        _ => panic!("expected NotExists"),
    }
}

#[test]
fn parse_self_join() {
    let q = parse("MATCH (a)-[:KNOWS]->(b), (a)-[:KNOWS]->(c) RETURN a, b, c").unwrap();
    assert_eq!(q.clauses[0].patterns.len(), 2);
}

#[test]
fn parse_left_arrow() {
    let q = parse("MATCH (a)<-[:FOLLOWS]-(b) RETURN a").unwrap();
    assert_eq!(
        q.clauses[0].patterns[0].triples[0].edge.direction,
        EdgeDirection::Left
    );
}

#[test]
fn parse_undirected() {
    let q = parse("MATCH (a)-[:RELATED]-(b) RETURN a").unwrap();
    assert_eq!(
        q.clauses[0].patterns[0].triples[0].edge.direction,
        EdgeDirection::Both
    );
}

#[test]
fn parse_limit() {
    let q = parse("MATCH (a)-[:KNOWS]->(b) RETURN a LIMIT 10").unwrap();
    assert_eq!(q.limit, Some(10));
}

#[test]
fn parse_anonymous_nodes_and_edges() {
    let q = parse("MATCH (:Person)-[]->(b) RETURN b").unwrap();
    let triple = &q.clauses[0].patterns[0].triples[0];
    assert!(triple.src.name.is_none());
    assert_eq!(triple.src.label.as_deref(), Some("Person"));
    assert!(triple.edge.name.is_none());
    assert!(triple.edge.edge_type.is_none());
}

#[test]
fn parse_named_edge() {
    let q = parse("MATCH (a)-[r:KNOWS]->(b) RETURN r").unwrap();
    assert_eq!(
        q.clauses[0].patterns[0].triples[0].edge.name.as_deref(),
        Some("r")
    );
}

#[test]
fn parse_return_with_alias() {
    let q = parse("MATCH (a)-[:KNOWS]->(b) RETURN a.name AS person_name").unwrap();
    assert_eq!(q.return_columns[0].expr, "a.name");
    assert_eq!(q.return_columns[0].alias.as_deref(), Some("person_name"));
}

#[test]
fn parse_order_by() {
    let q = parse("MATCH (a)-[:KNOWS]->(b) RETURN a ORDER BY a.name DESC LIMIT 5").unwrap();
    assert_eq!(q.order_by.len(), 1);
    assert!(!q.order_by[0].ascending);
    assert_eq!(q.limit, Some(5));
}

#[test]
fn parse_hop_range_variants() {
    assert_eq!(bindings::parse_hop_range("1..3").unwrap(), (1, 3));
    assert_eq!(bindings::parse_hop_range("2").unwrap(), (2, 2));
    assert_eq!(bindings::parse_hop_range("..5").unwrap(), (1, 5));
    assert_eq!(bindings::parse_hop_range("3..").unwrap(), (3, 10));
    assert!(bindings::parse_hop_range("5..2").is_err());
}

fn err(sql: &str) -> String {
    match parse(sql) {
        Err(e) => e.to_string(),
        Ok(q) => panic!("expected an error for {sql}, got {q:?}"),
    }
}

#[test]
fn clauses_out_of_order_are_errors_not_panics() {
    assert!(err("MATCH (a)-[:K]->(b) RETURN a WHERE a.x = 1").contains("WHERE"));
    assert!(err("MATCH (a)-[:K]->(b) ORDER BY a.x RETURN a").contains("RETURN"));
    assert!(err("MATCH (a)-[:K]->(b) RETURN a LIMIT 3 ORDER BY a").contains("ORDER BY"));
}

#[test]
fn duplicate_clause_is_an_error() {
    assert!(err("MATCH (a)-[:K]->(b) WHERE a.x = 1 WHERE b.y = 2 RETURN a").contains("WHERE"));
}

#[test]
fn bad_limit_is_an_error() {
    err("MATCH (a)-[:K]->(b) RETURN a LIMIT ten");
    err("MATCH (a)-[:K]->(b) RETURN a LIMIT 5 6");
    err("MATCH (a)-[:K]->(b) RETURN a LIMIT -1");
    assert_eq!(
        parse("MATCH (a)-[:K]->(b) RETURN a LIMIT 7;")
            .expect("parses")
            .limit,
        Some(7)
    );
}

#[test]
fn unclosed_in_quote_is_an_error() {
    err("MATCH (a)-[:K]->(b) IN 'people RETURN a");
    err("MATCH (a)-[:K]->(b) IN people extra RETURN a");
}

#[test]
fn unknown_and_malformed_predicates_are_errors() {
    err("MATCH (a)-[:K]->(b) WHERE a.name LIKE 'x%' RETURN a");
    err("MATCH (a)-[:K]->(b) WHERE a.x = 1 OR RETURN a");
    err("MATCH (a)-[:K]->(b) WHERE (a.x = 1 RETURN a");
    let q = parse("MATCH (a)-[:K]->(b) WHERE a.x = 1 OR a.x = 2 RETURN a").unwrap();
    assert!(matches!(
        q.where_predicates.as_slice(),
        [WherePredicate::Or(_)]
    ));
}

#[test]
fn not_exists_with_two_clauses_is_an_error() {
    err(
        "MATCH (a)-[:K]->(b) WHERE NOT EXISTS { MATCH (a)-[:X]->(b) MATCH (b)-[:Y]->(a) } \
         RETURN a",
    );
}

#[test]
fn keywords_and_operators_inside_literals_are_values() {
    let q = parse("MATCH (a)-[:K]->(b) WHERE a.note = 'x<y RETURN z' RETURN a").expect("parses");
    match &q.where_predicates[0] {
        WherePredicate::Equals { field, value, .. } => {
            assert_eq!(field, "note");
            assert_eq!(value, "x<y RETURN z");
        }
        other => panic!("expected Equals, got {other:?}"),
    }
    assert_eq!(q.return_columns.len(), 1);
}

#[test]
fn order_by_direction_is_case_insensitive() {
    let q = parse("MATCH (a)-[:K]->(b) RETURN a ORDER BY a.name desc, b.age asc").expect("parses");
    assert_eq!(q.order_by[0].expr, "a.name");
    assert!(!q.order_by[0].ascending);
    assert_eq!(q.order_by[1].expr, "b.age");
    assert!(q.order_by[1].ascending);
}

#[test]
fn empty_clause_sections_are_errors() {
    err("MATCH (a)-[:K]->(b) WHERE RETURN a");
    err("MATCH (a)-[:K]->(b) RETURN");
    err("MATCH (a)-[:K]->(b) RETURN a ORDER BY");
}

#[test]
fn parse_multiple_where_predicates() {
    let q =
        parse("MATCH (a)-[:KNOWS]->(b) WHERE a.name = 'Alice' AND b.age > 30 RETURN b").unwrap();
    assert_eq!(q.where_predicates.len(), 2);
}

#[test]
fn relationship_properties_and_id_need_a_fixed_length_edge() {
    let q = parse("MATCH (a)-[r:KNOWS]->(b) IN 'col' WHERE r.price > 12 RETURN r.price")
        .expect("a fixed-length relationship property parses");
    assert_eq!(
        q.edge_property_vars(),
        std::collections::HashSet::from(["r".to_string()])
    );
    let varlen = parse("MATCH (a)-[r:KNOWS*1..3]->(b) IN 'col' RETURN r.price")
        .expect_err("a path has no single property object");
    assert!(varlen.to_string().contains("variable-length"), "{varlen}");
    let varlen_id = parse("MATCH (a)-[r:KNOWS*1..3]->(b) IN 'col' RETURN id(r)")
        .expect_err("a path has no single edge id");
    assert!(
        varlen_id.to_string().contains("variable-length"),
        "{varlen_id}"
    );
    let varlen_id_where = parse("MATCH (a)-[r:KNOWS*1..3]->(b) WHERE id(r) = 'x' RETURN b")
        .expect_err("WHERE id(r) needs fixed-length edge");
    assert!(
        varlen_id_where.to_string().contains("variable-length"),
        "{varlen_id_where}"
    );
    parse("MATCH (a)-[r:KNOWS]->(b) WHERE r.price > 1 RETURN b")
        .expect("a relationship property without IN");
    parse("MATCH (a)-[r:KNOWS*1..3]->(b) RETURN a.name, r").expect("no relationship property");
}

#[test]
fn limit_and_offset_parse_in_order() {
    let q = parse("MATCH (a)-[:K]->(b) RETURN b ORDER BY b DESC LIMIT 5 OFFSET 2").unwrap();
    assert_eq!((q.limit, q.offset), (Some(5), Some(2)));
    assert!(!q.order_by[0].ascending);
    err("MATCH (a)-[:K]->(b) RETURN b OFFSET 2 LIMIT 5");
    err("MATCH (a)-[:K]->(b) RETURN b OFFSET x");
}
