// SPDX-License-Identifier: BUSL-1.1

//! Names the unnamed node between two triples of one chain.
//!
//! In `(a)-[:k]->()-[:k]->(c)` the middle node is one node. The chain parser
//! turns it into two triples, and an unnamed node leaves no binding, so the
//! second triple would range over every node instead of continuing from the
//! first triple's destination. A chain's middle node therefore gets one
//! compiler-chosen name, shared by both triples, and joins like any named node.
//!
//! The name opens with [`COMPILER_NAME_PREFIX`], so no query variable can
//! collide with it and every row that reaches a client has it stripped.

use super::super::ast::{COMPILER_NAME_PREFIX, MatchClause, MatchQuery, WherePredicate};

/// Give every unnamed node between two triples of a chain, in the query and in
/// its `NOT EXISTS` sub-patterns, one name that both triples share. One counter
/// runs over the whole query, so two different nodes never share a name.
pub(super) fn name_joining_nodes(query: &mut MatchQuery) {
    let mut next = 0usize;
    for clause in &mut query.clauses {
        name_clause(clause, &mut next);
    }
    for predicate in &mut query.where_predicates {
        name_predicate(predicate, &mut next);
    }
}

fn name_predicate(predicate: &mut WherePredicate, next: &mut usize) {
    match predicate {
        WherePredicate::NotExists { sub_pattern } => name_clause(sub_pattern, next),
        WherePredicate::And(parts) | WherePredicate::Or(parts) => {
            for part in parts {
                name_predicate(part, next);
            }
        }
        WherePredicate::Not(inner) => name_predicate(inner, next),
        WherePredicate::Equals { .. }
        | WherePredicate::Comparison { .. }
        | WherePredicate::NullComparison { .. }
        | WherePredicate::IsNull { .. }
        | WherePredicate::InList { .. }
        | WherePredicate::Id { .. }
        | WherePredicate::IdNullComparison { .. }
        | WherePredicate::IdIsNull { .. }
        | WherePredicate::IdInList { .. } => {}
    }
}

fn name_clause(clause: &mut MatchClause, next: &mut usize) {
    for chain in &mut clause.patterns {
        for i in 1..chain.triples.len() {
            let (before, after) = chain.triples.split_at_mut(i);
            let destination = &mut before[i - 1].dst;
            let source = &mut after[0].src;
            if destination.name.is_none() && source.name.is_none() {
                let name = format!("{COMPILER_NAME_PREFIX}node:{next}");
                *next += 1;
                destination.name = Some(name.clone());
                source.name = Some(name);
            }
        }
    }
}

#[cfg(test)]
mod tests {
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
}
