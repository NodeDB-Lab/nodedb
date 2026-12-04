// SPDX-License-Identifier: BUSL-1.1

//! Shared result construction for graph read handlers.

use serde_json::{Map, Value as JsonValue};

use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::data::executor::response_codec;

use super::super::super::result::DdlResult;

/// The one column of `GRAPH TRAVERSE`, `GRAPH NEIGHBORS` and `GRAPH PATH`: the
/// Data Plane's answer as one JSON text cell.
pub(crate) const GRAPH_RESULT_COLUMNS: &[ColumnSpec] =
    &[ColumnSpec::new("result", DdlColType::Text)];

/// Render a Data-Plane JSON payload as a single-column `result` row set.
///
/// An empty payload yields an empty result set with the schema still attached
/// so the entrypoint can decode column metadata — byte-identical to the pgwire
/// handler's empty `QueryResponse`.
pub(super) fn payload_to_rows(payload: &crate::bridge::envelope::Payload) -> Vec<DdlResult> {
    let columns = ColumnSpec::names(GRAPH_RESULT_COLUMNS);

    if payload.is_empty() {
        return vec![DdlResult::Rows(ShapedRows::text_rows(columns, Vec::new()))];
    }

    let json_text = response_codec::decode_payload_to_json(payload);
    let mut row = Map::new();
    row.insert("result".to_string(), JsonValue::String(json_text));

    vec![DdlResult::Rows(ShapedRows::text_rows(columns, vec![row]))]
}

/// Render one typed result object as a single-column `result` row set.
///
/// The cell keeps every value's type: a native client reads it as the
/// object, and pgwire and HTTP render it as JSON.
pub(super) fn value_to_rows(result: nodedb_types::Value) -> Vec<DdlResult> {
    let columns = ColumnSpec::names(GRAPH_RESULT_COLUMNS);
    let row = std::collections::BTreeMap::from([("result".to_string(), result)]);
    vec![DdlResult::Rows(ShapedRows::from_rows(
        columns,
        ShapedRows::text_types(1),
        vec![row],
    ))]
}
