// SPDX-License-Identifier: BUSL-1.1

//! The tail of a MATCH that reads node properties, run once the documents are
//! fetched.
//!
//! A node's document lives on one data plane core. A match is found on the cores
//! that own its edges, and no rule puts the two on one core. A core therefore
//! cannot evaluate `a.field` for every match it finds. For a query that reads
//! node properties, each core applies the predicates that read none and returns
//! the bindings. The control plane then fetches the document of every node the
//! bindings name ([`deferred_node_names`]) and applies what the cores left:
//! property predicates, ORDER BY keys, the RETURN projection, DISTINCT and the
//! OFFSET and LIMIT window ([`finish_deferred_rows`]).

use std::collections::{BTreeSet, HashSet};

use super::super::ast::MatchQuery;
use super::expansion::VarLenCaps;
use super::order;
use super::predicates::{self, PropertyLookup, QueryTail};
use super::properties::PrefetchedDocs;
use super::row::{
    Bound, attach_match_identity, lookup, match_bindings, strip_hidden, visible_fingerprint,
};
use super::types::BindingRow;
use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};
use crate::engine::graph::edge_store::EdgeStore;

/// The names of the nodes whose documents the query tail reads: the value each
/// row binds to a node variable the query takes a property of.
pub fn deferred_node_names(query: &MatchQuery, rows: &[BindingRow]) -> BTreeSet<String> {
    let edges = query.bound_edge_names();
    let variables: BTreeSet<&str> = query
        .property_accesses()
        .into_iter()
        .map(|(binding, _)| binding)
        .filter(|binding| !edges.iter().any(|e| e == binding))
        .collect();
    let mut names = BTreeSet::new();
    for row in rows {
        for variable in &variables {
            if let Bound::Text(name) = lookup(row, variable) {
                names.insert(name.to_string());
            }
        }
    }
    names
}

/// Apply the query tail — WHERE predicates, RETURN projection, DISTINCT,
/// and this core's share of ORDER BY / OFFSET / LIMIT — to a fully-expanded
/// set of binding rows.
pub(super) fn finalize_rows(
    query: &MatchQuery,
    mut rows: Vec<BindingRow>,
    csr: &CsrIndex,
    edge_store: &EdgeStore,
    varlen_caps: VarLenCaps,
    props: &PropertyLookup<'_>,
    overlay: Option<&GraphOverlayDelta>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let edge_vars: std::collections::HashSet<String> =
        query.bound_edge_names().into_iter().collect();
    let tail = predicates::QueryTail {
        edge_vars: &edge_vars,
        docs: props,
    };
    let defer_node_props = query.reads_node_properties();
    for predicate in &query.where_predicates {
        if defer_node_props && predicates::is_node_property_predicate(predicate, &edge_vars) {
            continue;
        }
        rows = predicates::apply_predicate(
            &rows,
            predicate,
            csr,
            edge_store,
            varlen_caps,
            &tail,
            overlay,
        )?;
    }
    if query.defers_tail() {
        return Ok(rows);
    }
    let identities: Vec<BindingRow> = if query.distinct {
        Vec::new()
    } else {
        rows.iter().map(match_bindings).collect()
    };
    let order_keys = if query.order_by.is_empty() {
        Vec::new()
    } else {
        rows.iter()
            .map(|row| order::order_values(query, &tail, row))
            .collect::<crate::Result<Vec<_>>>()?
    };
    if query.return_columns.is_empty() {
        rows.iter_mut().for_each(strip_hidden);
    } else {
        rows = predicates::project_columns(&rows, &query.return_columns, &tail)?;
    }
    if !query.order_by.is_empty() {
        for (row, keys) in rows.iter_mut().zip(order_keys) {
            order::attach_order_keys(row, keys);
        }
    }
    for (row, bindings) in rows.iter_mut().zip(identities) {
        attach_match_identity(row, bindings);
    }
    if query.distinct {
        let mut seen = HashSet::new();
        let mut kept = Vec::with_capacity(rows.len());
        for row in rows {
            if seen.insert(visible_fingerprint(&row)?) {
                kept.push(row);
            }
        }
        rows = kept;
    }
    order::push_down(query, &mut rows);
    Ok(rows)
}

/// Finish the bindings of a query that reads node properties, with the
/// documents of its nodes in `docs`. The rows leave as a client reads them.
pub fn finish_deferred_rows(
    query: &MatchQuery,
    mut rows: Vec<BindingRow>,
    docs: &PrefetchedDocs,
) -> crate::Result<Vec<BindingRow>> {
    let edge_vars: HashSet<String> = query.bound_edge_names().into_iter().collect();
    let tail = QueryTail {
        edge_vars: &edge_vars,
        docs,
    };
    if query.reads_node_properties() {
        for predicate in &query.where_predicates {
            if predicates::is_node_property_predicate(predicate, &edge_vars) {
                rows = predicates::apply_property_predicate(&rows, predicate, &tail)?;
            }
        }
    }

    if query.has_return_aggregates() {
        let aggregated = super::aggregate::aggregate_rows(query, &rows, &tail)?;
        return order::finish_match_rows(query, aggregated);
    }

    // ORDER BY keys read the bindings, so they are evaluated before the
    // projection drops them.
    let order_keys = if query.order_by.is_empty() {
        Vec::new()
    } else {
        rows.iter()
            .map(|row| order::order_values(query, &tail, row))
            .collect::<crate::Result<Vec<_>>>()?
    };

    if query.return_columns.is_empty() {
        rows.iter_mut().for_each(strip_hidden);
    } else {
        rows = predicates::project_columns(&rows, &query.return_columns, &tail)?;
    }
    for (row, keys) in rows.iter_mut().zip(order_keys) {
        order::attach_order_keys(row, keys);
    }
    order::finish_match_rows(query, rows)
}

/// Finish `rows` of a query that reads node properties as the control plane
/// does, with each document read from `props`, the store the rows came from.
#[cfg(test)]
pub(in crate::engine::graph::pattern::executor) fn finish_for_test(
    query: &MatchQuery,
    rows: Vec<BindingRow>,
    props: &super::predicates::PropertyLookup<'_>,
) -> crate::Result<Vec<BindingRow>> {
    use super::properties::NodeDocs;
    let mut docs = PrefetchedDocs::new(props.collection.map(str::to_string));
    if let Some(collection) = props.collection {
        for name in deferred_node_names(query, &rows) {
            if let Some(doc) = props.node_doc(collection, &name)? {
                docs.insert(name, doc);
            }
        }
    }
    finish_deferred_rows(query, rows, &docs)
}

/// Run `query` and return the rows a client reads: the executor's rows, and for
/// a query that reads node properties the tail the control plane runs on them.
#[cfg(test)]
pub(in crate::engine::graph::pattern::executor) fn execute_and_finish(
    query: &MatchQuery,
    ctx: super::core::MatchExecCtx<'_>,
) -> crate::Result<Vec<BindingRow>> {
    let props = ctx.props;
    let outcome = super::core::execute(query, ctx)?;
    if query.defers_tail() {
        finish_for_test(query, outcome.rows, props)
    } else {
        Ok(outcome.rows)
    }
}

#[cfg(test)]
#[path = "late_tail_tests.rs"]
mod tests;
