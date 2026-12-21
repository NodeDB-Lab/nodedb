use super::super::parse;
use super::*;

fn names(query: &MatchQuery) -> Vec<(Option<String>, Option<String>)> {
    query
        .clauses
        .iter()
        .flat_map(|c| &c.patterns)
        .flat_map(|p| &p.triples)
        .map(|t| (t.src.name.clone(), t.dst.name.clone()))
        .collect()
}

#[test]
fn an_unnamed_middle_node_is_one_node_for_both_triples() {
    let query = parse("MATCH (a)-[:k]->()-[:k]->(c)").unwrap();
    let triples = names(&query);
    assert_eq!(triples[0].0.as_deref(), Some("a"));
    assert_eq!(triples[1].1.as_deref(), Some("c"));
    assert!(triples[0].1.is_some(), "the middle node is named");
    assert_eq!(triples[0].1, triples[1].0, "both triples share the name");
    assert_eq!(query.bound_node_names(), vec!["a", "c"]);
}

#[test]
fn a_named_middle_node_and_an_end_node_keep_their_names() {
    let query = parse("MATCH (a)-[:k]->(m)-[:k]->()").unwrap();
    let triples = names(&query);
    assert_eq!(triples[0].1.as_deref(), Some("m"));
    assert_eq!(triples[1].0.as_deref(), Some("m"));
    assert_eq!(triples[1].1, None, "an end node stays unnamed");
    let single = parse("MATCH ()-[:k]->()").unwrap();
    assert_eq!(names(&single), vec![(None, None)]);
}

#[test]
fn two_middle_nodes_of_one_chain_and_of_two_chains_differ() {
    let query = parse("MATCH (a)-[:k]->()-[:k]->()-[:k]->(d), (x)-[:k]->()-[:k]->(z)").unwrap();
    let mut middles: Vec<String> = Vec::new();
    for chain in query.clauses.iter().flat_map(|c| &c.patterns) {
        for pair in chain.triples.windows(2) {
            middles.push(pair[0].dst.name.clone().unwrap());
        }
    }
    assert_eq!(middles.len(), 3);
    middles.sort();
    middles.dedup();
    assert_eq!(middles.len(), 3, "each middle node has its own name");
}

#[test]
fn a_not_exists_sub_pattern_does_not_share_a_name_with_the_query() {
    let query =
        parse("MATCH (a)-[:k]->()-[:k]->(c) WHERE NOT EXISTS { MATCH (c)-[:z]->()-[:z]->(d) }")
            .unwrap();
    let outer = query.clauses[0].patterns[0].triples[0].dst.name.clone();
    let inner = match &query.where_predicates[0] {
        WherePredicate::NotExists { sub_pattern } => {
            sub_pattern.patterns[0].triples[0].dst.name.clone()
        }
        other => panic!("expected NOT EXISTS, found {other:?}"),
    };
    assert!(outer.is_some() && inner.is_some());
    assert_ne!(outer, inner);
}
