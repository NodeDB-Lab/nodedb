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
#[path = "chain_nodes_tests.rs"]
mod tests;
