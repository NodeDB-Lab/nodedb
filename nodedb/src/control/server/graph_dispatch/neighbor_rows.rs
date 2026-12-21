// SPDX-License-Identifier: BUSL-1.1

//! Decode of `NeighborsMulti` rows: `{src, label, node[, id][, properties][, weight]}`.
//!
//! A local broadcast and a remote `dispatch_route` return the same msgpack
//! array, since the same op produces it on any node. A row carries no
//! orientation: `src` is the frontier node and `node` its neighbour in the
//! direction the hop ran.

use std::collections::HashMap;

use nodedb_types::Value;

/// One crossed edge as a hop row.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NeighborRow {
    /// The frontier node the hop expanded.
    pub src: String,
    pub label: String,
    /// The neighbour reached.
    pub node: String,
    /// Parallel edge identifier (`""` for the default simple edge).
    pub id: String,
    /// The edge's property object, when the hop returns properties.
    pub properties: Option<HashMap<String, Value>>,
    /// Edge weight, when `with_weights` was asked and `!= 1.0`.
    pub weight: Option<f64>,
}

impl NeighborRow {
    /// Effective numeric weight (`1.0` when omitted).
    pub(crate) fn edge_weight(&self) -> f64 {
        self.weight.unwrap_or(1.0)
    }
}

/// Decode raw Data-Plane response bytes into rows.
///
/// A payload that is not an array, or a row without a non-empty string
/// `src` and `node`, fails with a `Codec` error naming the row. Dropping it
/// returns a partial neighbor set as a complete one. `label` and `id` are ""
/// when absent. `properties` is absent or nil when the hop returns none, else
/// the edge's stored property image as `bin`, decoded to its typed fields.
pub(crate) fn decode_neighbor_rows(payload: &[u8]) -> crate::Result<Vec<NeighborRow>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }
    let Value::Array(items) = crate::data::executor::response_codec::decode_payload_value(payload)?
    else {
        return Err(crate::Error::Codec {
            detail: "graph neighbor rows: payload is not an array".into(),
        });
    };
    items
        .into_iter()
        .enumerate()
        .map(|(index, item)| decode_row(index, item))
        .collect()
}

fn decode_row(index: usize, item: Value) -> crate::Result<NeighborRow> {
    let mut fields = match item {
        Value::Object(fields) => fields,
        other => return Err(row_err(index, format!("is not a map: {other:?}"))),
    };
    let src = non_empty_string(&mut fields, "src")
        .ok_or_else(|| row_err(index, "lacks a non-empty string `src`".into()))?;
    let node = non_empty_string(&mut fields, "node")
        .ok_or_else(|| row_err(index, "lacks a non-empty string `node`".into()))?;
    let label = optional_string(&mut fields, "label", index)?;
    let id = optional_string(&mut fields, "id", index)?;
    let properties = match fields.remove("properties") {
        None | Some(Value::Null) => None,
        Some(Value::Bytes(image)) => {
            Some(nodedb_graph::decode_edge_properties(&image).map_err(|e| {
                row_err(
                    index,
                    format!("edge ({src})-[{label}]->({node}) properties do not decode: {e}"),
                )
            })?)
        }
        Some(other) => {
            return Err(row_err(
                index,
                format!("has `properties` that are not a stored property image: {other:?}"),
            ));
        }
    };
    let weight = match fields.remove("weight") {
        None | Some(Value::Null) => None,
        Some(Value::Float(w)) => Some(w),
        Some(Value::Integer(i)) => Some(i as f64),
        Some(other) => {
            return Err(row_err(
                index,
                format!("has a non-numeric `weight`: {other:?}"),
            ));
        }
    };
    Ok(NeighborRow {
        src,
        label,
        node,
        id,
        properties,
        weight,
    })
}

fn optional_string(
    fields: &mut HashMap<String, Value>,
    key: &str,
    index: usize,
) -> crate::Result<String> {
    match fields.remove(key) {
        None | Some(Value::Null) => Ok(String::new()),
        Some(Value::String(value)) => Ok(value),
        Some(other) => Err(row_err(
            index,
            format!("has a non-string `{key}`: {other:?}"),
        )),
    }
}

fn non_empty_string(fields: &mut HashMap<String, Value>, key: &str) -> Option<String> {
    match fields.remove(key) {
        Some(Value::String(s)) if !s.is_empty() => Some(s),
        _ => None,
    }
}

fn row_err(index: usize, what: String) -> crate::Error {
    crate::Error::Codec {
        detail: format!("graph neighbor row {index} {what}"),
    }
}

#[cfg(test)]
#[path = "neighbor_rows_tests.rs"]
mod tests;
