// SPDX-License-Identifier: BUSL-1.1

//! The key that names one columnar row.
//!
//! A single-column primary key names a row by that column's value. A
//! composite primary key names it by a `Value::Array` of every key column,
//! in schema column order. `nodedb_columnar::pk_index::encode_pk` encodes
//! both shapes to the bytes the insert path binds, so a key read from a row
//! here finds that row in the primary-key index.

use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;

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
mod tests {
    use nodedb_columnar::MutationEngine;
    use nodedb_columnar::pk_index::encode_pk;
    use nodedb_types::columnar::{ColumnDef, ColumnType};

    use super::*;

    fn composite_schema() -> ColumnarSchema {
        ColumnarSchema::new(vec![
            ColumnDef::required("region", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ])
        .expect("schema")
    }

    #[test]
    fn single_key_is_the_column_value() {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::nullable("v", ColumnType::Int64),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ])
        .expect("schema");
        let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
        let row = vec![Value::Integer(9), Value::Integer(3)];
        assert_eq!(cols.key_of(&row, "c").expect("key"), Value::Integer(3));
    }

    #[test]
    fn composite_key_lists_every_key_column_in_schema_order() {
        let schema = composite_schema();
        let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
        let row = vec![
            Value::String("eu".into()),
            Value::Integer(10),
            Value::Integer(1),
        ];
        let key = cols.key_of(&row, "c").expect("key");
        assert_eq!(
            key,
            Value::Array(vec![Value::String("eu".into()), Value::Integer(1)])
        );
        let engine = MutationEngine::new("c".into(), schema);
        assert_eq!(
            encode_pk(&key),
            engine.encode_pk_from_row(&row).expect("row key")
        );
    }

    #[test]
    fn keyless_schema_is_refused() {
        let schema =
            ColumnarSchema::new(vec![ColumnDef::nullable("v", ColumnType::Int64)]).expect("schema");
        assert!(ColumnarKeyColumns::require(&schema, "DELETE").is_err());
    }

    #[test]
    fn composite_key_filter_pins_every_key_column() {
        let schema = composite_schema();
        let cols = ColumnarKeyColumns::require(&schema, "DELETE").expect("key");
        let keys = vec![Value::Array(vec![
            Value::String("eu".into()),
            Value::Integer(1),
        ])];
        let filter = cols.key_filter(&schema, &keys, "c").expect("filter");
        assert_eq!(filter.op, FilterOp::Or);
        assert_eq!(filter.clauses.len(), 1);
        let fields: Vec<&str> = filter.clauses[0].iter().map(|f| f.field.as_str()).collect();
        assert_eq!(fields, vec!["region", "id"]);
        assert!(cols.key_filter(&schema, &[Value::Integer(1)], "c").is_err());
    }
}
