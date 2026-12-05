// SPDX-License-Identifier: BUSL-1.1

//! WHERE predicate application and RETURN column projection.

use nodedb_types::Value;

use super::super::ast::{ReturnColumn, WherePredicate};
use super::expansion::VarLenCaps;
use super::predicates_eval::{NotExistsExec, filter_rows_by_predicate};
pub(super) use super::properties::QueryTail;
use super::types::BindingRow;
use crate::engine::graph::csr::{CsrIndex, GraphOverlayDelta};
use crate::engine::graph::edge_store::EdgeStore;
use crate::engine::sparse::btree::SparseEngine;

/// Borrowed context needed to resolve a MATCH property predicate
/// (`WHERE a.field = 'v'`) against a node's stored document.
///
/// A graph node's properties live as a document in the sparse engine. The
/// document is NOT keyed by the user-visible node-id string — it is keyed by
/// `StorageKey::for_surrogate(surrogate)`, the fixed-width hex form of the
/// row's global surrogate. A graph node and its same-pk document share one
/// surrogate (the CSR node surrogate is set from the edge surrogate
/// allocated by the same pk-keyed allocator), so the fetch chain is:
/// `node name → Surrogate (via `csr`) → StorageKey → sparse.get`.
///
/// The CSR/graph is keyed per `(database_id, tenant_id)` only, so the collection
/// holding the document comes from the MATCH query's `IN '<collection>'`
/// clause (`collection`). All of this is threaded as ONE param through the
/// predicate pipeline rather than as loose arguments.
pub struct PropertyLookup<'a> {
    pub sparse: &'a SparseEngine,
    pub csr: &'a CsrIndex,
    pub database_id: u64,
    pub tenant_id: u64,
    /// The `IN '<collection>'` collection under the name the edge store and the
    /// CSR hold it by, with its database's qualifier.
    pub collection: Option<&'a str>,
    /// Where the node collection keeps its documents, and the cut a
    /// versioned read takes.
    pub document_cut: DocumentCut,
    /// The cut a relationship property is read at: the MATCH's own graph
    /// read scope.
    pub edge_cut: nodedb_physical::physical_plan::GraphReadScope,
    /// The reading transaction's staged edge puts in the collection. A
    /// staged put's property object replaces the stored one.
    pub staged_edges: Option<&'a super::edge_props::StagedEdgeProperties>,
    /// The node collection's schema when it stores strict rows (Binary
    /// Tuples). `None` reads a node document as msgpack.
    pub strict_schema: Option<&'a nodedb_types::columnar::StrictSchema>,
}

/// How a node's document is read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum DocumentCut {
    /// A plain collection: the current document.
    #[default]
    Plain,
    /// A bitemporal collection: the newest version at or before the
    /// system-time ordinal `system_as_of` (`None` = current) whose valid
    /// time contains `valid_at_ms` (`None` = any). The ordinal is the cut
    /// the MATCH reads its edges at, so documents and edges split alike.
    Versioned {
        system_as_of: Option<i64>,
        valid_at_ms: Option<i64>,
    },
}

/// Whether `predicate` reads a property of a node variable: `a.field` where
/// `a` is not a relationship. The data plane leaves these to the control plane
/// when a query reads node properties, because the node's document may live on
/// another core.
pub(super) fn is_node_property_predicate(
    predicate: &WherePredicate,
    edge_vars: &std::collections::HashSet<String>,
) -> bool {
    match predicate {
        WherePredicate::Equals { binding, field, .. }
        | WherePredicate::Comparison { binding, field, .. }
        | WherePredicate::NullComparison { binding, field, .. }
        | WherePredicate::IsNull { binding, field, .. }
        | WherePredicate::InList { binding, field, .. } => {
            !field.is_empty() && !edge_vars.contains(binding)
        }
        WherePredicate::And(parts) | WherePredicate::Or(parts) => parts
            .iter()
            .any(|part| is_node_property_predicate(part, edge_vars)),
        WherePredicate::Not(inner) => is_node_property_predicate(inner, edge_vars),
        WherePredicate::NotExists { .. } => false,
    }
}

/// Keep the rows that satisfy a property predicate, reading each node's
/// document through `tail`.
pub(super) fn apply_property_predicate(
    rows: &[BindingRow],
    predicate: &WherePredicate,
    tail: &QueryTail<'_>,
) -> Result<Vec<BindingRow>, crate::Error> {
    filter_rows_by_predicate(rows, predicate, tail, None)
}

/// Apply a WHERE predicate to filter rows under Kleene three-valued logic.
pub(super) fn apply_predicate(
    rows: &[BindingRow],
    predicate: &WherePredicate,
    csr: &CsrIndex,
    _edge_store: &EdgeStore,
    varlen_caps: VarLenCaps,
    tail: &QueryTail<'_>,
    overlay: Option<&GraphOverlayDelta>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let not_exists = NotExistsExec {
        csr,
        varlen_caps,
        overlay,
    };
    filter_rows_by_predicate(rows, predicate, tail, Some(&not_exists))
}

/// Test-only entry to the node-property predicate: `node_id.field <op>
/// expected` against the node's stored document, `expected` coerced as a
/// WHERE literal is. A node without a document, or a document without the
/// field, fails.
#[cfg(test)]
pub(super) fn check_property_for_test(
    props: &PropertyLookup<'_>,
    node_id: &str,
    field: &str,
    op: &super::super::ast::ComparisonOp,
    expected: &str,
) -> Result<bool, crate::Error> {
    let expected_value = super::predicates_eval::coerce_literal(expected);
    Ok(
        super::properties::node_property(props, node_id, field)?.is_some_and(|stored| {
            nodedb_query::truth::Edge::Filter.admits(super::properties::compare_truth(
                *op,
                &stored,
                &expected_value,
            ))
        }),
    )
}

/// Project RETURN columns from rows, each cell the exact typed value.
///
/// A non-dotted expr (`a`, or an aliased binding) projects what the row
/// binds: a node name, edge text, or NULL. A dotted expr projects a
/// property: `a.field` from node `a`'s stored document, `r.field` from the
/// property object relationship `r` captured. A variable that is unbound or
/// NULL, a node with no document, and a missing field project NULL. A node
/// property with no `IN '<collection>'` clause is a typed `BadRequest`,
/// never a silent NULL.
pub(super) fn project_columns(
    rows: &[BindingRow],
    columns: &[ReturnColumn],
    tail: &QueryTail<'_>,
) -> Result<Vec<BindingRow>, crate::Error> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let mut projected = BindingRow::new();
        for col in columns {
            let key = col.alias.as_deref().unwrap_or(&col.expr);
            let value = match col.expr.split_once('.') {
                Some((binding, field)) => tail.property(row, binding, field)?,
                None => row.get(&col.expr).cloned(),
            };
            projected.insert(key.to_string(), value.unwrap_or(Value::Null));
        }
        out.push(projected);
    }
    Ok(out)
}

#[cfg(test)]
#[path = "predicates_tests.rs"]
mod tests;
