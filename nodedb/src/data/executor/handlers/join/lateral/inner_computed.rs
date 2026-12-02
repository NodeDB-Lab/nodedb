// SPDX-License-Identifier: BUSL-1.1

//! The evaluated entries of a LATERAL inner SELECT list.
//!
//! The inner scan returns stored inner rows. Each evaluated inner entry then
//! evaluates per inner row and joins that row under its alias, so the merged
//! row carries it under `<lateral alias>.<alias>`.

use std::borrow::Cow;
use std::collections::HashMap;

use crate::bridge::envelope::ErrorCode;
use crate::bridge::expr_eval::ComputedColumn;
use nodedb_query::expr::WHOLE_ROW_COLUMN;
use nodedb_query::working_field::{lateral_outer_column, lateral_outer_name};
use nodedb_types::Value;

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
    let outer_value = if outer.is_empty() {
        Value::Object(HashMap::new())
    } else {
        crate::data::executor::doc_format::decode_document_value(outer)?
    };
    let mut row = crate::data::executor::doc_format::decode_document_value(inner)?;
    let (Value::Object(outer_fields), Value::Object(fields)) = (outer_value, &mut row) else {
        return Err(crate::Error::Codec {
            detail: "LATERAL outer or inner row is not an object".into(),
        });
    };
    let evaluated: Vec<Value> = {
        let lookup = |field: &str| {
            if field == WHOLE_ROW_COLUMN {
                let mut whole = fields.clone();
                for (key, value) in &outer_fields {
                    let qualified = if outer_alias.is_empty() || key.contains('.') {
                        key.clone()
                    } else {
                        format!("{outer_alias}.{key}")
                    };
                    whole.insert(lateral_outer_name(&qualified), value.clone());
                }
                return Some(Cow::Owned(Value::Object(whole)));
            }
            if let Some(outer_key) = lateral_outer_column(field) {
                return lookup_outer(&outer_fields, outer_alias, outer_key).map(Cow::Borrowed);
            }
            fields.get(field).map(Cow::Borrowed)
        };
        computed
            .iter()
            .map(|column| column.expr.eval_with(&lookup, crs))
            .collect::<Result<Vec<_>, _>>()?
    };
    for (column, value) in computed.iter().zip(evaluated) {
        fields.insert(column.alias.clone(), value);
    }
    zerompk::to_msgpack_vec(&row).map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("LATERAL inner row with computed columns: {error}"),
    })
}

fn lookup_outer<'a>(
    outer_fields: &'a HashMap<String, Value>,
    outer_alias: &str,
    outer_key: &str,
) -> Option<&'a Value> {
    if let Some(value) = outer_fields.get(outer_key) {
        return Some(value);
    }
    if outer_alias.is_empty() {
        return None;
    }
    let bare = outer_key.strip_prefix(outer_alias)?.strip_prefix('.')?;
    (!bare.contains('.'))
        .then(|| outer_fields.get(bare))
        .flatten()
}
