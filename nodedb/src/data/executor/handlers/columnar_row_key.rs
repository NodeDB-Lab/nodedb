// SPDX-License-Identifier: BUSL-1.1

//! The key that names one columnar row.
//!
//! A single-column primary key names a row by that column's value. A
//! composite primary key names it by a `Value::Array` of every key column,
//! in schema column order. `nodedb_columnar::pk_index::encode_pk` encodes
//! both shapes to the bytes the insert path binds, so a key read from a row
//! here finds that row in the primary-key index.
//!
//! The R-tree names a columnar row by those same key bytes, rendered as text
//! by [`columnar_spatial_doc_id`].

use nodedb_columnar::pk_index::encode_composite_pk;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;

/// Keeps a columnar-family row's R-tree key apart from a document row's hex
/// storage key.
const SPATIAL_DOC_ID_PREFIX: &str = "pk:";

/// The R-tree key of a columnar-family row: its encoded primary key.
pub(in crate::data::executor) fn columnar_spatial_doc_id(pk_bytes: &[u8]) -> String {
    format!("{SPATIAL_DOC_ID_PREFIX}{}", hex::encode(pk_bytes))
}

/// The encoded primary key a [`columnar_spatial_doc_id`] renders. `None` for
/// an id of any other form.
pub(in crate::data::executor) fn columnar_spatial_doc_pk(doc_id: &str) -> Option<Vec<u8>> {
    hex::decode(doc_id.strip_prefix(SPATIAL_DOC_ID_PREFIX)?).ok()
}

/// The encoded primary key of `row`, a row of `schema` in schema column
/// order: the bytes the primary-key index binds for the row.
pub(in crate::data::executor) fn columnar_row_pk(
    schema: &ColumnarSchema,
    row: &[Value],
) -> Vec<u8> {
    let parts: Vec<&Value> = schema
        .columns
        .iter()
        .zip(row)
        .filter(|(column, _)| column.primary_key)
        .map(|(_, value)| value)
        .collect();
    encode_composite_pk(&parts)
}

/// [`columnar_spatial_doc_id`] of `row`, a row of `schema` in schema column
/// order.
pub(in crate::data::executor) fn columnar_row_spatial_doc_id(
    schema: &ColumnarSchema,
    row: &[Value],
) -> String {
    columnar_spatial_doc_id(&columnar_row_pk(schema, row))
}

/// The schema columns that form a columnar row's key, in schema order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::data::executor) struct ColumnarKeyColumns {
    indices: Vec<usize>,
}

impl ColumnarKeyColumns {
    /// The key columns of `schema`.
    ///
    /// `Internal` with the standard "columnar {op_name} requires a PRIMARY
    /// KEY column" error when the schema declares no key column.
    pub(in crate::data::executor) fn require(
        schema: &ColumnarSchema,
        op_name: &str,
    ) -> crate::Result<Self> {
        let indices: Vec<usize> = schema
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key)
            .map(|(i, _)| i)
            .collect();
        if indices.is_empty() {
            return Err(crate::Error::Internal {
                detail: format!("columnar {op_name} requires a PRIMARY KEY column"),
            });
        }
        Ok(Self { indices })
    }

    /// The key of `row`, a row in schema column order.
    ///
    /// `Internal` when `row` holds no cell for a key column.
    pub(in crate::data::executor) fn key_of(
        &self,
        row: &[Value],
        collection: &str,
    ) -> crate::Result<Value> {
        let cell = |idx: usize| {
            row.get(idx).cloned().ok_or_else(|| crate::Error::Internal {
                detail: format!(
                    "columnar '{collection}': row holds {} cells, no primary-key cell {idx}",
                    row.len()
                ),
            })
        };
        match self.indices.as_slice() {
            [single] => cell(*single),
            many => many
                .iter()
                .map(|idx| cell(*idx))
                .collect::<crate::Result<Vec<Value>>>()
                .map(Value::Array),
        }
    }

    /// A filter that matches exactly the rows `keys` names.
    ///
    /// A single-column key filters `column IN (keys)`. A composite key
    /// filters an OR of one AND group per key, each group pinning every key
    /// column. `Internal` when a composite key is not an array of one value
    /// per key column.
    pub(in crate::data::executor) fn key_filter(
        &self,
        schema: &ColumnarSchema,
        keys: &[Value],
        collection: &str,
    ) -> crate::Result<ScanFilter> {
        let column = |idx: usize| {
            schema
                .columns
                .get(idx)
                .map(|c| c.name.clone())
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!("columnar '{collection}': no key column {idx}"),
                })
        };
        if let [single] = self.indices.as_slice() {
            return Ok(ScanFilter {
                field: column(*single)?,
                op: FilterOp::In,
                value: Value::Array(keys.to_vec()),
                clauses: Vec::new(),
                expr: None,
            });
        }
        let mut clauses = Vec::with_capacity(keys.len());
        for key in keys {
            let parts = match key {
                Value::Array(parts) if parts.len() == self.indices.len() => parts,
                other => {
                    return Err(crate::Error::Internal {
                        detail: format!(
                            "columnar '{collection}': key {other:?} is not an array of {} \
                             key-column values",
                            self.indices.len()
                        ),
                    });
                }
            };
            let group = self
                .indices
                .iter()
                .zip(parts)
                .map(|(idx, part)| {
                    Ok(ScanFilter {
                        field: column(*idx)?,
                        op: FilterOp::Eq,
                        value: part.clone(),
                        clauses: Vec::new(),
                        expr: None,
                    })
                })
                .collect::<crate::Result<Vec<_>>>()?;
            clauses.push(group);
        }
        Ok(ScanFilter {
            field: String::new(),
            op: FilterOp::Or,
            value: Value::Null,
            clauses,
            expr: None,
        })
    }
}

#[cfg(test)]
#[path = "columnar_row_key_tests.rs"]
mod tests;
