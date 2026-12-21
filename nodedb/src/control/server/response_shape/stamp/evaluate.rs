// SPDX-License-Identifier: BUSL-1.1

//! Evaluates the Control-Plane computed columns of a result set, row by row,
//! and writes each value into the flat row under its alias.
//!
//! Rows run in slice order and columns in SELECT-list order. The row document
//! an expression sees is built once per row and updated with each stamped
//! column's alias, so a later column reads an earlier alias exactly as SQL
//! left-to-right evaluation does.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::control::sequence::SequenceAccess;
use crate::control::server::response_shape::schema::CpComputedColumn;
use crate::control::server::response_shape::types::ShapedRow;

use super::substitute::resolve_accessors;

/// Stamp every computed column onto every row.
///
/// A sequence accessor error keeps its own class (`42704` for an unknown
/// sequence, `55000` for a prerequisite-state refusal), and an evaluation
/// error such as division by zero keeps `22012`.
pub fn stamp_rows(
    rows: &mut [ShapedRow],
    columns: &[CpComputedColumn],
    access: &dyn SequenceAccess,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    for row in rows.iter_mut() {
        let mut doc = row_document(row);
        for column in columns {
            let resolved = resolve_accessors(&column.expr, &doc, access, crs)?;
            let value = resolved.eval(&doc, crs)?;
            if let Some(map) = doc.as_object_mut() {
                map.insert(column.alias.clone(), value.clone());
            }
            row.insert(column.alias.clone(), value);
        }
    }
    Ok(())
}

/// The flat row as the document an expression evaluates against.
fn row_document(row: &ShapedRow) -> Value {
    Value::Object(
        row.iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect::<HashMap<String, Value>>(),
    )
}

#[cfg(test)]
#[path = "evaluate_tests.rs"]
mod tests;
