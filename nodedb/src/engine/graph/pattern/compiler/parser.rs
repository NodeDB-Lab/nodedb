// SPDX-License-Identifier: BUSL-1.1

//! MATCH query parsing entry points.

use super::super::ast::*;
use super::bindings;
use super::clauses::{parse_order_by, parse_return, parse_where};
use super::helpers::{bad, find_keyword_all, is_word_byte, split_top_level_commas, top_level_mask};

/// The clauses after the patterns, in the order they must appear.
const CLAUSES: [&str; 6] = ["IN", "WHERE", "RETURN", "ORDER BY", "LIMIT", "OFFSET"];

/// Parse a MATCH query string into a `MatchQuery` AST.
///
/// Grammar: `[OPTIONAL] MATCH <patterns> ... [IN <collection>]
/// [WHERE <predicates>] [RETURN <columns>] [ORDER BY <columns>]
/// [LIMIT <n>] [OFFSET <n>]`, with an optional trailing `;`. Each clause appears at most
/// once and in this order. Clause keywords match only at the top level,
/// never inside a literal, a quoted name, or brackets. Any text a clause
/// cannot read is a `BadRequest` error.
pub fn parse(sql: &str) -> crate::Result<MatchQuery> {
    let text = sql.trim();
    let text = text.strip_suffix(';').unwrap_or(text).trim_end();
    let mask = top_level_mask(text);

    // `(order index, keyword start, keyword end)` of every clause present.
    let mut found: Vec<(usize, usize, usize)> = Vec::new();
    for (index, keyword) in CLAUSES.iter().enumerate().skip(1) {
        let hits = find_keyword_all(text, &mask, keyword);
        if hits.len() > 1 {
            return Err(bad(format!("MATCH: {keyword} given more than once")));
        }
        found.extend(hits.into_iter().map(|(s, e)| (index, s, e)));
    }
    // `IN` names the collection only between the patterns and the first
    // other clause. Elsewhere it is part of that clause's text.
    let first_other = found.iter().map(|f| f.1).min().unwrap_or(text.len());
    let in_hits: Vec<_> = find_keyword_all(text, &mask, "IN")
        .into_iter()
        .filter(|(s, _)| *s < first_other)
        .collect();
    if in_hits.len() > 1 {
        return Err(bad("MATCH: IN given more than once"));
    }
    found.extend(in_hits.into_iter().map(|(s, e)| (0, s, e)));
    found.sort_by_key(|f| f.1);
    for pair in found.windows(2) {
        if pair[0].0 > pair[1].0 {
            return Err(bad(format!(
                "MATCH: {} must come before {}",
                CLAUSES[pair[1].0], CLAUSES[pair[0].0]
            )));
        }
    }

    let pattern_end = found.first().map_or(text.len(), |f| f.1);
    let mut query = MatchQuery {
        clauses: parse_match_clauses(&text[..pattern_end])?,
        where_predicates: Vec::new(),
        return_columns: Vec::new(),
        distinct: false,
        limit: None,
        offset: None,
        order_by: Vec::new(),
        collection: None,
    };

    for (n, &(index, _, keyword_end)) in found.iter().enumerate() {
        let section_end = found.get(n + 1).map_or(text.len(), |next| next.1);
        let section = text[keyword_end..section_end].trim();
        match index {
            0 => query.collection = Some(parse_in_target(section)?),
            1 => query.where_predicates = parse_where(section)?,
            2 => {
                let (columns, distinct) = parse_return(section)?;
                query.return_columns = columns;
                query.distinct = distinct;
            }
            3 => query.order_by = parse_order_by(section)?,
            4 => query.limit = Some(parse_count("LIMIT", section)?),
            _ => query.offset = Some(parse_count("OFFSET", section)?),
        }
    }
    super::super::aggregate_ast::validate_return_and_order(&query)?;
    check_edge_property_access(&query)?;
    super::chain_nodes::name_joining_nodes(&mut query);
    Ok(query)
}

/// The non-negative row count after LIMIT or OFFSET.
fn parse_count(keyword: &str, section: &str) -> crate::Result<usize> {
    section.parse::<usize>().map_err(|_| {
        bad(format!(
            "MATCH: {keyword} needs a non-negative integer, found '{section}'"
        ))
    })
}

/// A relationship property `r.field` reads one edge's property object. It
/// needs a fixed-length relationship, because a variable-length one binds a
/// path of edges.
fn check_edge_property_access(query: &MatchQuery) -> crate::Result<()> {
    let vars = query.edge_property_vars();
    let id_vars = query.id_call_edge_vars();
    for edge in query.edge_bindings() {
        if let Some(name) = edge.name.as_deref()
            && edge.is_variable_length()
        {
            if vars.contains(name) {
                return Err(bad(format!(
                    "MATCH: '{name}' is a variable-length relationship, which binds a path; \
                     a property such as '{name}.<field>' needs a fixed-length relationship"
                )));
            }
            if id_vars.contains(name) {
                return Err(bad(format!(
                    "MATCH: '{name}' is a variable-length relationship, which binds a path; \
                     'id({name})' needs a fixed-length relationship"
                )));
            }
        }
    }
    Ok(())
}

/// Read the collection after `IN`: one quoted string or one bare word.
fn parse_in_target(section: &str) -> crate::Result<String> {
    let name = match section.chars().next() {
        Some(quote @ ('\'' | '"')) => {
            let rest = section.strip_prefix(quote).unwrap_or(section);
            let (inner, after) = rest.split_once(quote).ok_or_else(|| {
                bad(format!(
                    "MATCH: unclosed quote in IN collection '{section}'"
                ))
            })?;
            if !after.trim().is_empty() {
                return Err(bad(format!(
                    "MATCH: unexpected text after the IN collection: '{section}'"
                )));
            }
            inner
        }
        _ if section.contains(char::is_whitespace) => {
            return Err(bad(format!(
                "MATCH: IN takes one collection name, found '{section}'"
            )));
        }
        _ => section,
    };
    if name.is_empty() {
        return Err(bad("MATCH: IN needs a collection name"));
    }
    Ok(name.to_string())
}

/// Parse MATCH and OPTIONAL MATCH clauses from the pattern section. The
/// section must start with a clause, and every clause needs a pattern.
pub(in crate::engine::graph::pattern) fn parse_match_clauses(
    section: &str,
) -> crate::Result<Vec<MatchClause>> {
    let section = section.trim();
    let mask = top_level_mask(section);

    // `(clause start, pattern start, optional)` per MATCH keyword.
    let mut starts: Vec<(usize, usize, bool)> = Vec::new();
    for (s, e) in find_keyword_all(section, &mask, "MATCH") {
        let before = section[..s].trim_end().as_bytes();
        let optional = before.len() >= 8
            && before[before.len() - 8..].eq_ignore_ascii_case(b"OPTIONAL")
            && (before.len() == 8 || !is_word_byte(before[before.len() - 9]))
            && mask[before.len() - 8];
        let clause_start = if optional { before.len() - 8 } else { s };
        starts.push((clause_start, e, optional));
    }

    match starts.first() {
        None => return Err(bad("no MATCH clause found")),
        Some(&(0, _, _)) => {}
        Some(&(first, _, _)) => {
            return Err(bad(format!(
                "MATCH: unexpected text before MATCH: '{}'",
                section[..first].trim()
            )));
        }
    }

    let mut clauses = Vec::with_capacity(starts.len());
    for (n, &(_, pattern_start, optional)) in starts.iter().enumerate() {
        let pattern_end = starts.get(n + 1).map_or(section.len(), |next| next.0);
        let patterns = parse_pattern_chains(section[pattern_start..pattern_end].trim())?;
        clauses.push(MatchClause { patterns, optional });
    }
    Ok(clauses)
}

/// Parse comma-separated pattern chains.
fn parse_pattern_chains(text: &str) -> crate::Result<Vec<PatternChain>> {
    let chain_texts = split_top_level_commas(text);
    let mut chains = Vec::new();
    for chain_text in chain_texts {
        chains.push(parse_single_chain(chain_text.trim())?);
    }
    Ok(chains)
}

/// Parse a single pattern chain: `(a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c)`.
fn parse_single_chain(text: &str) -> crate::Result<PatternChain> {
    let mut triples = Vec::new();
    let mut pos = 0;

    let (first_node, consumed) = bindings::parse_node_binding(&text[pos..])?;
    pos += consumed;
    let mut prev_node = first_node;

    while pos < text.len() {
        let remaining = text[pos..].trim_start();
        if remaining.is_empty() {
            break;
        }
        pos = text.len() - remaining.len();

        let (edge, edge_consumed) = bindings::parse_edge_binding(&text[pos..])?;
        pos += edge_consumed;

        let remaining = text[pos..].trim_start();
        pos = text.len() - remaining.len();
        let (next_node, node_consumed) = bindings::parse_node_binding(&text[pos..])?;
        pos += node_consumed;

        triples.push(PatternTriple {
            src: prev_node,
            edge,
            dst: next_node.clone(),
        });
        prev_node = next_node;
    }

    if triples.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: format!("empty pattern chain: '{text}'"),
        });
    }

    Ok(PatternChain { triples })
}
