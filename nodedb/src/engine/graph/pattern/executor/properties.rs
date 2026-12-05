// SPDX-License-Identifier: BUSL-1.1

//! Property reads for `WHERE` and `RETURN`: `a.field` for a node variable,
//! `r.field` for a relationship variable.
//!
//! A node's properties live as a document in the sparse engine. A
//! relationship's properties are the object the row captured where the edge
//! was bound ([`super::edge_props`]). Both answer the exact stored
//! [`Value`], and both compare through [`Value::sql_order`].

use std::collections::HashSet;

use nodedb_query::truth::{Truth, sql_eq, sql_gt, sql_gte, sql_lt, sql_lte, sql_ne};
use nodedb_types::Value;

use super::super::ast::{ComparisonOp, parse_id_call};
use super::predicates::{DocumentCut, PropertyLookup};
use super::row::{Bound, edge_id, edge_properties, lookup};
use super::types::BindingRow;

/// Where a query's tail finds the stored document of a node.
pub(super) trait NodeDocs {
    /// The `IN '<collection>'` collection, `None` when the query names none.
    fn collection(&self) -> Option<&str>;

    /// The stored document of `node` in `collection`. `Ok(None)` when the node
    /// has none.
    fn node_doc(&self, collection: &str, node: &str) -> crate::Result<Option<Value>>;
}

impl NodeDocs for PropertyLookup<'_> {
    fn collection(&self) -> Option<&str> {
        self.collection
    }

    fn node_doc(&self, collection: &str, node: &str) -> crate::Result<Option<Value>> {
        fetch_node_doc(self, collection, node)
    }
}

/// Node documents fetched before the tail runs, keyed by node name.
///
/// The control plane builds one when a query reads node properties: it asks the
/// core that owns the collection's documents for every node the matches name.
#[derive(Debug, Default)]
pub struct PrefetchedDocs {
    collection: Option<String>,
    docs: std::collections::HashMap<String, Value>,
}

impl PrefetchedDocs {
    /// An empty set for the query's `IN '<collection>'` collection.
    pub fn new(collection: Option<String>) -> Self {
        Self {
            collection,
            docs: std::collections::HashMap::new(),
        }
    }

    /// Record the stored document of `node`.
    pub fn insert(&mut self, node: String, doc: Value) {
        self.docs.insert(node, doc);
    }
}

impl NodeDocs for PrefetchedDocs {
    fn collection(&self) -> Option<&str> {
        self.collection.as_deref()
    }

    fn node_doc(&self, _collection: &str, node: &str) -> crate::Result<Option<Value>> {
        Ok(self.docs.get(node).cloned())
    }
}

/// What the query tail reads properties with: which variables are edges,
/// and how a node's document is found.
pub(super) struct QueryTail<'a> {
    /// The query's edge variables. A dotted access on one of these reads the
    /// relationship's properties.
    pub edge_vars: &'a HashSet<String>,
    pub docs: &'a dyn NodeDocs,
}

impl QueryTail<'_> {
    /// The value of `binding.field` in `row`. `Ok(None)` when the row binds
    /// `binding` to nothing, or the node or edge holds no such field.
    pub(super) fn property(
        &self,
        row: &BindingRow,
        binding: &str,
        field: &str,
    ) -> crate::Result<Option<Value>> {
        let name = match lookup(row, binding) {
            Bound::Unbound | Bound::Null => return Ok(None),
            Bound::Text(name) => name,
        };
        if !self.edge_vars.contains(binding) {
            return node_property(self.docs, name, field);
        }
        match edge_properties(row, binding) {
            Some(Value::Object(fields)) => Ok(fields.get(field).cloned()),
            Some(other) => Err(crate::Error::Internal {
                detail: format!(
                    "MATCH: relationship '{binding}' carries properties that are not an \
                     object: {other:?}"
                ),
            }),
            None => Err(crate::Error::Internal {
                detail: format!(
                    "MATCH: relationship '{binding}' reached '{binding}.{field}' without its \
                     captured properties"
                ),
            }),
        }
    }

    /// Resolve `id(<binding>)` on `row`. For an edge variable returns the
    /// edge's explicit `edge_id` (`""` for default simple edges); for a node
    /// variable returns the node identity string. Returns `None` when unbound
    /// or `Null`.
    pub(super) fn id_value(&self, row: &BindingRow, binding: &str) -> Option<Value> {
        match lookup(row, binding) {
            Bound::Unbound | Bound::Null => None,
            Bound::Text(text) => {
                if !self.edge_vars.contains(binding) {
                    return Some(Value::String(text.to_string()));
                }
                Some(Value::String(
                    edge_id(row, binding).unwrap_or("").to_string(),
                ))
            }
        }
    }

    /// Evaluate a RETURN or ORDER BY expression: `id(var)`, `<var>.<field>`, or `<var>`.
    pub(super) fn eval_expr(&self, row: &BindingRow, expr: &str) -> crate::Result<Option<Value>> {
        if let Some(binding) = parse_id_call(expr) {
            return Ok(self.id_value(row, binding));
        }
        match expr.split_once('.') {
            Some((binding, field)) => self.property(row, binding, field),
            None => Ok(row.get(expr).cloned()),
        }
    }
}

/// `field` of node `node_id`'s stored document. `Ok(None)` when the node has
/// no document or the document lacks `field`. A query with no
/// `IN '<collection>'` is a `BadRequest`: a property is unresolvable without
/// one, so it is never a silent NULL.
pub(super) fn node_property(
    docs: &dyn NodeDocs,
    node_id: &str,
    field: &str,
) -> crate::Result<Option<Value>> {
    let Some(collection) = docs.collection() else {
        if field == nodedb_types::DEFAULT_IDENTITY_COLUMN {
            return Ok(Some(Value::String(node_id.to_string())));
        }
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH property `{node_id}.{field}` requires an `IN '<collection>'` clause to \
                 resolve node properties"
            ),
        });
    };
    Ok(match docs.node_doc(collection, node_id)? {
        Some(Value::Object(mut map)) => map.remove(field),
        Some(_) | None => None,
    })
}

/// `stored <op> expected` in Kleene three-valued logic through
/// [`Value::sql_order`]. A `NULL` operand or incomparable pair evaluates to
/// [`Truth::Unknown`].
pub(super) fn compare_truth(op: ComparisonOp, stored: &Value, expected: &Value) -> Truth {
    match op {
        ComparisonOp::Eq => sql_eq(stored, expected),
        ComparisonOp::Neq => sql_ne(stored, expected),
        ComparisonOp::Lt => sql_lt(stored, expected),
        ComparisonOp::Lte => sql_lte(stored, expected),
        ComparisonOp::Gt => sql_gt(stored, expected),
        ComparisonOp::Gte => sql_gte(stored, expected),
    }
}

/// Fetch and decode the stored document for `node_id` within `collection`.
///
/// Returns `Ok(Some(doc))` when the document is present and decoded,
/// `Ok(None)` when the node has no stored document, and `Err` for storage
/// or decode errors.
///
/// The document is keyed by the node's GLOBAL SURROGATE, not by the node-id
/// string: `node_id → Surrogate` resolves through the CSR (a graph node and
/// its same-pk document share one surrogate), and `StorageKey::for_surrogate`
/// gives the redb key. A node unknown to the partition, or with no surrogate
/// set, has no document.
fn fetch_node_doc(
    props: &PropertyLookup<'_>,
    collection: &str,
    node_id: &str,
) -> crate::Result<Option<Value>> {
    let Some(surrogate) = props.csr.node_surrogate(collection, node_id) else {
        return Ok(None);
    };
    let doc_id = crate::engine::document::store::key::StorageKey::for_surrogate(surrogate);
    let stored = match props.document_cut {
        DocumentCut::Plain => {
            props
                .sparse
                .get(props.database_id, props.tenant_id, collection, &doc_id)?
        }
        DocumentCut::Versioned {
            system_as_of,
            valid_at_ms,
        } => props.sparse.versioned_get_as_of(
            props.database_id,
            props.tenant_id,
            collection,
            &doc_id,
            system_as_of,
            valid_at_ms,
        )?,
    };
    let Some(bytes) = stored else {
        return Ok(None);
    };

    if let Some(schema) = props.strict_schema
        && let Some(doc) =
            crate::data::executor::strict_format::binary_tuple_to_row_value(&bytes, schema)
    {
        return Ok(Some(doc));
    }

    // A stored body is an object context: a plain map or a native object.
    let doc = nodedb_types::decode_object(&bytes).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("decode graph node `{node_id}` document: {e}"),
    })?;
    Ok(Some(doc))
}

#[cfg(test)]
mod tests {
    use nodedb_query::truth::Edge;

    use super::*;

    #[test]
    fn compare_orders_typed_values() {
        let price = Value::Decimal("12.50".parse().expect("decimal"));
        assert_eq!(
            compare_truth(ComparisonOp::Gt, &price, &Value::Integer(12)),
            Truth::True
        );
        assert_eq!(
            compare_truth(ComparisonOp::Lt, &price, &Value::Float(13.0)),
            Truth::True
        );
        assert_eq!(
            compare_truth(ComparisonOp::Eq, &price, &Value::Float(12.5)),
            Truth::True
        );
        assert_eq!(
            compare_truth(ComparisonOp::Gt, &price, &Value::Integer(13)),
            Truth::False
        );
        assert_eq!(
            compare_truth(ComparisonOp::Neq, &price, &Value::Integer(12)),
            Truth::True
        );
        assert_eq!(
            compare_truth(ComparisonOp::Eq, &Value::Null, &Value::Integer(12)),
            Truth::Unknown
        );
        assert_eq!(
            compare_truth(ComparisonOp::Neq, &Value::Null, &Value::Integer(12)),
            Truth::Unknown
        );
    }

    /// An incomparable pair is Unknown under every operator, its negation included.
    #[test]
    fn an_incomparable_pair_holds_under_no_operator() {
        let pairs = [
            (Value::String("abc".into()), Value::Integer(5)),
            (Value::Bool(true), Value::Integer(1)),
        ];
        for (stored, expected) in pairs {
            for op in [
                ComparisonOp::Eq,
                ComparisonOp::Neq,
                ComparisonOp::Lt,
                ComparisonOp::Lte,
                ComparisonOp::Gt,
                ComparisonOp::Gte,
            ] {
                let t = compare_truth(op, &stored, &expected);
                assert_eq!(t, Truth::Unknown, "{stored:?} {op:?} {expected:?}");
                assert!(!Edge::Filter.admits(t), "{stored:?} {op:?} {expected:?}");
            }
        }
    }
}
