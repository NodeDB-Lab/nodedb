// SPDX-License-Identifier: BUSL-1.1

//! The evaluated entries of a LATERAL inner SELECT list.
//!
//! The inner scan returns stored inner rows. Each evaluated inner entry then
//! evaluates per inner row and joins that row under its alias, so the merged
//! row carries it under `<lateral alias>.<alias>`.

use crate::bridge::envelope::ErrorCode;
use crate::bridge::expr_eval::ComputedColumn;
use crate::data::executor::handlers::join::merge_join_docs_binary;
use nodedb_query::working_field::LATERAL_OUTER_QUALIFIER;

/// The inner computed columns a LATERAL plan carries. Empty bytes hold none.
pub(super) fn decode_inner_computed(bytes: &[u8]) -> Result<Vec<ComputedColumn>, ErrorCode> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| ErrorCode::Internal {
        detail: format!("malformed LATERAL inner computed columns: {e}"),
    })
}

/// `inner` with each column of `computed` added under its alias.
///
/// A column evaluates over the inner fields under their own names and each
/// outer field under the marked outer qualifier, as the planner names outer
/// columns. So an inner entry that reads an outer column reads this outer
/// row, even when the inner relation has the outer relation's name. Every
/// column reads the row as it stood before any of them joined it.
pub(super) fn extend_inner_row(
    outer: &[u8],
    inner: &[u8],
    outer_alias: &str,
    computed: &[ComputedColumn],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<u8>> {
    // The outer row keys a single relation's fields `alias.column` here, the
    // way a merged outer row keys them already.
    let qualified = merge_join_docs_binary(outer, None, outer_alias, "")?;
    let qualified = crate::data::executor::doc_format::decode_document_value(&qualified)?;
    let mut row = crate::data::executor::doc_format::decode_document_value(inner)?;
    let (nodedb_types::Value::Object(outer_fields), nodedb_types::Value::Object(fields)) =
        (qualified, &mut row)
    else {
        return Err(crate::Error::Codec {
            detail: "LATERAL outer or inner row is not an object".into(),
        });
    };
    let mut scope_fields = fields.clone();
    for (key, value) in outer_fields {
        scope_fields.insert(format!("{LATERAL_OUTER_QUALIFIER}.{key}"), value);
    }
    let scope = nodedb_types::Value::Object(scope_fields);
    for column in computed {
        let value = column.expr.eval(&scope, crs)?;
        fields.insert(column.alias.clone(), value);
    }
    zerompk::to_msgpack_vec(&row).map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("LATERAL inner row with computed columns: {error}"),
    })
}
