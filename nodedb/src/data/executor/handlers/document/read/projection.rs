// SPDX-License-Identifier: BUSL-1.1

//! Projection and computed-column application for document scans.
//!
//! A projection key absent from the row maps to SQL NULL. Skipping a missing
//! key would drop the column from the response and break the pgwire
//! RowDescription contract.

use crate::bridge::expr_eval::ComputedColumn;

/// Apply projection and computed columns on raw msgpack bytes.
///
/// Native decoding preserves field types in projected and computed values. A missing
/// projection key is written as NULL. A computed column whose alias is also
/// projected keeps the projected value, so a window alias already on the
/// row is not overwritten.
pub(in crate::data::executor) fn apply_projection_msgpack(
    data: &[u8],
    computed_cols: &[ComputedColumn],
    projection: &[String],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    if computed_cols.is_empty() && projection.is_empty() {
        return Ok(data.to_vec());
    }

    let doc = crate::data::executor::doc_format::decode_document_value(data)?;
    let mut fields =
        std::collections::HashMap::with_capacity(projection.len() + computed_cols.len());
    for column in projection {
        fields.insert(
            column.clone(),
            doc.get(column)
                .cloned()
                .unwrap_or(nodedb_types::Value::Null),
        );
    }
    for computed in computed_cols {
        if projection.iter().any(|column| column == &computed.alias) {
            continue;
        }
        fields.insert(computed.alias.clone(), computed.expr.eval(&doc, crs)?);
    }
    let buf = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(fields)).map_err(|error| {
        crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("projected document cannot encode: {error}"),
        }
    })?;

    Ok(buf)
}

#[cfg(test)]
#[path = "projection_tests.rs"]
mod tests;
