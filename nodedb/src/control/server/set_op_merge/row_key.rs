// SPDX-License-Identifier: BUSL-1.1

//! Row identity for set-operation merging.
//!
//! A merged row is a flat row body: a plain map or a native object
//! `[7, {...}]`. The caller has already unwrapped any `{id, data}` scan
//! envelope under its plan's row shape.
//!
//! Rows compare by column position. Each branch's positions come from the
//! plan: `QueryOp::SetOp::columns` names the row key of every output column
//! of the branch in SELECT-list order. The value at each position reads
//! typed, plain or native, through the shared canonical value identity
//! (`msgpack_scan::group_key::encode_group_values`): `5`, `5.0` and `5.00`
//! are one value of any numeric type, a string stays a string, and a nested
//! object compares independent of its map order.
//!
//! A `*` expands into its source's declared column order when the source
//! has one: a strict, columnar or timeseries collection, or a derived table
//! or CTE whose body's positions are known
//! (`output_schema::set_op_columns`). Such a branch is positional like any
//! other.
//!
//! A `*` over a schemaless source has no positional order, so its branch
//! declares no positions (an empty column list). When any branch is such a
//! `*`, every branch's rows compare by column name instead, as a set of
//! name/value pairs. This is the only case that leaves position order.

use nodedb_types::{ObjectView, Value};

use crate::util::value_identity::{canonical_text, named_row_identity, ordered};

/// How the rows of one set operation compare.
pub(super) enum RowComparison<'a> {
    /// By position: each branch's output column keys, in branch order.
    Positional(&'a [Vec<String>]),
    /// By column name, because a schemaless `*` branch declares no
    /// positions.
    Named,
}

impl<'a> RowComparison<'a> {
    /// The comparison for branches with these declared columns. `columns`
    /// holds one entry per branch.
    pub(super) fn for_branches(columns: &'a [Vec<String>], branches: usize) -> crate::Result<Self> {
        if columns.len() != branches {
            return Err(crate::Error::Internal {
                detail: format!(
                    "set operation declares columns for {} of its {branches} branches",
                    columns.len()
                ),
            });
        }
        if columns.iter().any(Vec::is_empty) {
            return Ok(Self::Named);
        }
        let mut counts = columns.iter().map(Vec::len);
        let first = counts.next().unwrap_or_default();
        if counts.any(|count| count != first) {
            return Err(crate::Error::BadRequest {
                detail: "each UNION / INTERSECT / EXCEPT query must have the same number of \
                         columns"
                    .to_string(),
            });
        }
        Ok(Self::Positional(columns))
    }

    /// The identity of one row of branch `branch`.
    pub(super) fn identity(&self, branch: usize, row: &[u8]) -> crate::Result<Vec<String>> {
        match self {
            Self::Positional(columns) => {
                let view = ObjectView::new(row).map_err(|e| decode_error(row, e))?;
                let keys = columns.get(branch).ok_or_else(|| crate::Error::Internal {
                    detail: format!("set operation has no columns for branch {branch}"),
                })?;
                keys.iter()
                    .map(|key| {
                        let value = view
                            .get(key)
                            .map_err(|e| decode_error(row, e))?
                            .unwrap_or(Value::Null);
                        canonical_text(&[ordered(value)])
                    })
                    .collect()
            }
            // A set of pairs: the identity holds no column order.
            Self::Named => named_row_identity(row),
        }
    }
}

fn decode_error(row: &[u8], detail: impl std::fmt::Display) -> crate::Error {
    crate::Error::Codec {
        detail: format!(
            "set-op merge: a {}-byte row is not a row object: {detail}",
            row.len()
        ),
    }
}

#[cfg(test)]
#[path = "row_key_tests.rs"]
mod tests;
