// SPDX-License-Identifier: Apache-2.0

//! Judges a row by the append rule before the row is stored.
//!
//! A writer that logs or votes on a row before it appends it must know that
//! the append takes the row. [`RowAdmission`] runs the append itself on a
//! scratch memtable, so the verdict and the append are one rule.

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::error::ColumnarError;

use super::core::ColumnarMemtable;

/// Judges rows of one schema. It holds no row.
pub struct RowAdmission {
    scratch: ColumnarMemtable,
}

impl RowAdmission {
    /// Judge rows of `schema`.
    pub fn new(schema: &ColumnarSchema) -> Self {
        Self {
            scratch: ColumnarMemtable::new(schema),
        }
    }

    /// The error [`ColumnarMemtable::append_row`] answers for `values`, or
    /// `Ok` when it stores them.
    pub fn check(&mut self, values: &[Value]) -> Result<(), ColumnarError> {
        self.scratch.append_row(values)?;
        self.scratch.truncate_to(0);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnType};

    use super::*;

    fn admission(column_type: ColumnType) -> RowAdmission {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("v", column_type),
        ])
        .expect("valid schema");
        RowAdmission::new(&schema)
    }

    fn row(value: Value) -> Vec<Value> {
        vec![Value::String("a".into()), value]
    }

    /// Wrong value: `Ok`, so the row fails at its append. Mutation that turns
    /// it red: return `Ok` without the append.
    #[test]
    fn text_a_column_cannot_store_is_refused() {
        let text = |s: &str| row(Value::String(s.into()));
        assert!(matches!(
            admission(ColumnType::Json).check(&text("x")),
            Err(ColumnarError::JsonParse { ref column, .. }) if column == "v"
        ));
        for column_type in [ColumnType::Uuid, ColumnType::Ulid] {
            assert!(matches!(
                admission(column_type).check(&text("nope")),
                Err(ColumnarError::TypeMismatch { ref column, .. }) if column == "v"
            ));
        }
        assert!(matches!(
            admission(ColumnType::Range).check(&text("nope")),
            Err(ColumnarError::RangeParse { ref column, .. }) if column == "v"
        ));
    }

    /// A refused row and an admitted row leave nothing behind, so each row is
    /// judged alone.
    #[test]
    fn a_verdict_leaves_no_row() {
        let mut admission = admission(ColumnType::Json);
        admission
            .check(&row(Value::String("{\"a\":1}".into())))
            .expect("JSON text");
        admission
            .check(&row(Value::String("x".into())))
            .expect_err("not JSON");
        admission.check(&row(Value::Null)).expect("NULL");
        assert!(admission.scratch.is_empty());
        assert!(admission.scratch.columns().iter().all(|c| c.len() == 0));
    }
}
