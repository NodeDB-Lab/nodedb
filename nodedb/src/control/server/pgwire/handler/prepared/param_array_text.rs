// SPDX-License-Identifier: BUSL-1.1

//! Text-format array parameter decoder (`{1,3}`, `{"a,b",NULL}`, `{}`).
//!
//! Converts PostgreSQL `{...}` array literals sent over pgwire text format
//! (or binary `TEXT`/`UNKNOWN` passthrough) into [`nodedb_sql::ParamValue::Array`]
//! using the shared parser in [`nodedb_types::pg_array_text`].

use nodedb_types::pg_array_text::{PgArrayItem, PgArrayTextError, parse_pg_array};
use pgwire::api::Type;
use pgwire::error::PgWireResult;

use super::param_typed::pg_error;

/// Parse a PostgreSQL `{...}` array text parameter whose element wire type is
/// `member`, decoding each non-NULL element via `element`.
pub(super) fn text_array(
    text: &str,
    member: &Type,
    index: usize,
    element: &dyn Fn(&str, &Type, usize) -> PgWireResult<nodedb_sql::ParamValue>,
) -> PgWireResult<nodedb_sql::ParamValue> {
    let items = parse_pg_array(text).map_err(|err| match err {
        PgArrayTextError::TooManyDimensions => pg_error(
            "54000",
            format!(
                "number of array dimensions exceeds the maximum allowed in parameter ${}",
                index + 1
            ),
        ),
        PgArrayTextError::Syntax { detail } => pg_error(
            "22P02",
            format!(
                "malformed array literal \"{text}\" for parameter ${}: {detail}",
                index + 1
            ),
        ),
    })?;
    convert_items(items, member, index, element)
}

fn convert_items(
    items: Vec<PgArrayItem>,
    member: &Type,
    index: usize,
    element: &dyn Fn(&str, &Type, usize) -> PgWireResult<nodedb_sql::ParamValue>,
) -> PgWireResult<nodedb_sql::ParamValue> {
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let val = match item {
            PgArrayItem::Null => nodedb_sql::ParamValue::Null,
            PgArrayItem::Text(s) => element(&s, member, index)?,
            PgArrayItem::Array(sub) => convert_items(sub, member, index, element)?,
        };
        out.push(val);
    }
    Ok(nodedb_sql::ParamValue::Array(out))
}

#[cfg(test)]
#[path = "param_array_text_tests.rs"]
mod tests;
