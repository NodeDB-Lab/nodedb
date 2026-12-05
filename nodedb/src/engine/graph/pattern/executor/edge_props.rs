// SPDX-License-Identifier: BUSL-1.1

//! Relationship properties: `r.price` for a bound edge variable `r`.
//!
//! The core that traverses an edge holds it, so the property object is
//! captured there, at bind time, into a hidden key of the row
//! ([`super::row::edge_properties_key`]). A row resumed on another core or
//! node carries it along, so a `WHERE` or `RETURN` on any later core reads
//! the exact typed values the edge stores.
//!
//! The object is the transaction's staged put of the edge when it staged
//! one, else the stored version at the MATCH's cut. The crossed edge names
//! its own collection (the CSR interns it per edge), so the read needs no
//! `IN '<collection>'`.

use std::collections::{HashMap, HashSet};

use nodedb_types::{DatabaseId, TenantId, Value};

use super::predicates::PropertyLookup;
use super::row::edge_properties_key;
use super::types::BindingRow;
use crate::engine::graph::edge_store::{EdgeRef, EdgeStore};

/// A transaction's staged edge puts: `(collection, src, label, dst, edge_id)` →
/// the staged property image.
pub type StagedEdgeProperties = HashMap<(String, String, String, String, String), Vec<u8>>;

/// One physical edge a pattern crossed. `collection` is the collection the
/// edge is stored under, as the CSR or the store holds it, or `None` for an
/// edge only the transaction's staged overlay holds.
#[derive(Debug, Clone, Copy)]
pub(super) struct CrossedEdge<'e> {
    pub collection: Option<&'e str>,
    pub src: &'e str,
    pub label: &'e str,
    pub dst: &'e str,
    pub edge_id: &'e str,
}

/// Which edge variables one execution captures properties for, and where it
/// reads them.
#[derive(Clone, Copy)]
pub(super) struct EdgeCapture<'a> {
    pub vars: &'a HashSet<String>,
    pub edge_store: &'a EdgeStore,
    pub props: &'a PropertyLookup<'a>,
}

impl<'a> EdgeCapture<'a> {
    /// The capture for a query reading the properties of `vars`, or `None`
    /// when it reads no relationship property.
    pub(super) fn for_query(
        vars: &'a HashSet<String>,
        edge_store: &'a EdgeStore,
        props: &'a PropertyLookup<'a>,
    ) -> Option<Self> {
        (!vars.is_empty()).then_some(Self {
            vars,
            edge_store,
            props,
        })
    }

    /// Record `edge`'s property object on `row` when the query reads
    /// properties of `var`.
    pub(super) fn capture(
        &self,
        row: &mut BindingRow,
        var: &str,
        edge: CrossedEdge<'_>,
    ) -> crate::Result<()> {
        if !self.vars.contains(var) {
            return Ok(());
        }
        let fields = fetch_edge_properties(self.edge_store, self.props, edge)?;
        row.insert(edge_properties_key(var), Value::Object(fields));
        Ok(())
    }
}

/// The property object of the physical `edge`. An edge with no properties,
/// or no version at the cut, is `{}`.
pub(super) fn fetch_edge_properties(
    edge_store: &EdgeStore,
    props: &PropertyLookup<'_>,
    edge: CrossedEdge<'_>,
) -> crate::Result<HashMap<String, Value>> {
    let CrossedEdge {
        collection,
        src,
        label,
        dst,
        edge_id,
    } = edge;
    let stored;
    let image: &[u8] = match staged_image(props, edge)? {
        Some(image) => image,
        None => {
            let collection = collection.ok_or_else(|| crate::Error::Internal {
                detail: format!(
                    "MATCH: edge ({src})-[{label}]->({dst}) is neither stored under a collection \
                     nor staged"
                ),
            })?;
            stored = read_stored(edge_store, props, collection, src, label, dst, edge_id)?;
            stored.as_slice()
        }
    };
    nodedb_graph::decode_edge_properties(image).map_err(|e| crate::Error::Codec {
        detail: format!("MATCH: edge ({src})-[{label}]->({dst}) properties do not decode: {e}"),
    })
}

/// The transaction's staged image of `edge`. An edge whose collection is
/// unknown (staged only) matches the staged puts of its endpoints, label, and
/// edge ID in any collection, and more than one is ambiguous: the row binds
/// one edge.
fn staged_image<'s>(
    props: &PropertyLookup<'s>,
    edge: CrossedEdge<'_>,
) -> crate::Result<Option<&'s [u8]>> {
    let Some(staged) = props.staged_edges else {
        return Ok(None);
    };
    let CrossedEdge {
        collection,
        src,
        label,
        dst,
        edge_id,
    } = edge;
    if let Some(collection) = collection {
        let key = (
            collection.to_string(),
            src.to_string(),
            label.to_string(),
            dst.to_string(),
            edge_id.to_string(),
        );
        return Ok(staged.get(&key).map(Vec::as_slice));
    }
    let mut matches = staged
        .iter()
        .filter(|((_, s, l, d, eid), _)| s == src && l == label && d == dst && eid == edge_id);
    let first = matches.next();
    if let Some(((other, _, _, _, _), _)) = matches.next() {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH: the transaction staged edge ({src})-[{label}]->({dst}) in more than one \
                 collection, including '{other}'; name one with IN '<collection>'"
            ),
        });
    }
    Ok(first.map(|(_, image)| image.as_slice()))
}

/// The stored image of the edge at the MATCH's cut, empty when the edge has
/// no version there.
fn read_stored(
    edge_store: &EdgeStore,
    props: &PropertyLookup<'_>,
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
) -> crate::Result<Vec<u8>> {
    let scope = props.edge_cut;
    let cutoff = scope
        .cutoff_ordinal()
        .ok_or_else(|| crate::Error::BadRequest {
            detail: nodedb_physical::physical_plan::ALL_VERSIONS_REFUSED.into(),
        })?;
    let edge = EdgeRef::new(
        DatabaseId::new(props.database_id),
        TenantId::new(props.tenant_id),
        collection,
        src,
        label,
        dst,
    )
    .with_id(edge_id);
    Ok(edge_store
        .ceiling_resolve_edge(edge, cutoff, scope.valid_at_ms)?
        .unwrap_or_default())
}

#[cfg(test)]
pub(super) use super::edge_props_tests as tests;
