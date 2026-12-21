// SPDX-License-Identifier: BUSL-1.1

//! Implicit-edge extraction primitives shared by the INSERT / DELETE / UPDATE
//! lifecycle paths: edge-field decode, label-default resolution, and
//! weight-property encoding.

use memchr::memmem;

/// Default edge label when a document omits `_type`. Mirrors the historical
/// Data-Plane `maybe_register_edge` default.
pub(super) const DEFAULT_EDGE_LABEL: &str = "edge";

/// One implicit edge extracted from a document write.
pub(super) struct ImplicitEdge {
    pub(super) collection: String,
    pub(super) src: String,
    pub(super) dst: String,
    pub(super) label: String,
    /// `Some(w)` when the document carried a finite numeric `weight`.
    pub(super) weight: Option<f64>,
    /// Edge id owned by the document, from [`implicit_edge_id`].
    pub(super) edge_id: String,
}

/// Prefix of every implicit-edge id. A user-supplied edge `ID` must not start
/// with it: the graph write ingress refuses it through
/// [`is_reserved_edge_id`].
const IMPLICIT_EDGE_ID_PREFIX: &str = "_doc:";

/// True when `edge_id` is in the range reserved for implicit edges.
pub fn is_reserved_edge_id(edge_id: &str) -> bool {
    edge_id.starts_with(IMPLICIT_EDGE_ID_PREFIX)
}

/// The edge id of the implicit edge owned by the document with `surrogate`.
///
/// INSERT, UPDATE and DELETE all derive the id here, so each document owns one
/// edge and no two documents of a collection share one.
pub(super) fn implicit_edge_id(surrogate: u32) -> String {
    format!("{IMPLICIT_EDGE_ID_PREFIX}{surrogate}")
}

/// Read a document body `value` and extract an implicit edge when it carries
/// `_from` and `_to` string fields.
///
/// The body is an object context: a plain msgpack map from a SQL write or a
/// native tagged object from a native document put. Both read through
/// [`nodedb_types::ObjectView`].
///
/// A cheap byte pre-filter skips the decode for the overwhelming majority of
/// documents that are not edges. `_type` defaults to `"edge"`; `weight` is
/// carried only when present, numeric and finite. `surrogate` is the
/// document's surrogate and names the edge.
pub(super) fn extract_edge(collection: &str, surrogate: u32, value: &[u8]) -> Option<ImplicitEdge> {
    // An unbound surrogate would give every such document one shared id.
    if surrogate == 0 {
        return None;
    }
    // Pre-filter: an edge document's body always contains the literal key
    // bytes `_from`. Avoid decoding non-edge documents on the hot path.
    memmem::find(value, b"_from")?;

    let view = nodedb_types::ObjectView::new(value).ok()?;
    let mut src: Option<String> = None;
    let mut dst: Option<String> = None;
    let mut label: Option<String> = None;
    let mut weight: Option<f64> = None;
    for entry in view.fields() {
        let (key, bytes) = entry.ok()?;
        if !matches!(key, "_from" | "_to" | "_type" | "weight") {
            continue;
        }
        let value = view.decode_value(bytes).ok()?;
        let text = || match &value {
            nodedb_types::Value::String(s) => Some(s.clone()),
            _ => None,
        };
        match key {
            "_from" => src = text(),
            "_to" => dst = text(),
            "_type" => label = text(),
            _ => {
                weight = nodedb_graph::property_weight(&value).filter(|w| w.is_finite());
            }
        }
    }

    let src = src?;
    let dst = dst?;
    Some(ImplicitEdge {
        collection: collection.to_string(),
        src,
        dst,
        label: resolve_edge_label(label.as_deref()),
        weight,
        edge_id: implicit_edge_id(surrogate),
    })
}

/// Resolve the edge label, substituting [`DEFAULT_EDGE_LABEL`] when a document
/// omits `_type`. Shared by the INSERT, DELETE, and UPDATE paths so an
/// `EdgeDelete` / `EdgePut` always uses the same label the matching write
/// created.
pub(super) fn resolve_edge_label(label: Option<&str>) -> String {
    label.unwrap_or(DEFAULT_EDGE_LABEL).to_owned()
}

/// Encode `{"weight": <w>}` as the stored edge-property object: the native
/// tagged object `nodedb_graph::encode_edge_properties` writes and
/// `extract_weight_from_properties` reads to derive the CSR edge weight.
pub(super) fn weight_properties(weight: f64) -> crate::Result<Vec<u8>> {
    nodedb_graph::encode_edge_properties(std::collections::HashMap::from([(
        "weight".to_string(),
        nodedb_types::Value::Float(weight),
    )]))
    .map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("implicit edge weight properties: {e}"),
    })
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
