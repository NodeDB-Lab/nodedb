// SPDX-License-Identifier: Apache-2.0

//! `ColumnarMemtable` struct, construction, and plain accessors.

use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

use super::column_data::ColumnData;

/// Default flush threshold: 64K rows per memtable.
pub const DEFAULT_FLUSH_THRESHOLD: usize = 65_536;

/// In-memory columnar buffer that accumulates INSERTs.
///
/// Each column is stored as a typed vector. The memtable flushes to a
/// compressed segment when the row count reaches the threshold.
pub struct ColumnarMemtable {
    pub(super) schema: ColumnarSchema,
    pub(super) columns: Vec<ColumnData>,
    pub(super) row_count: usize,
    pub(super) flush_threshold: usize,
}

impl ColumnarMemtable {
    /// Create a new empty memtable for the given schema.
    pub fn new(schema: &ColumnarSchema) -> Self {
        Self::with_threshold(schema, DEFAULT_FLUSH_THRESHOLD)
    }

    /// Create with a custom flush threshold.
    pub fn with_threshold(schema: &ColumnarSchema, flush_threshold: usize) -> Self {
        let columns = schema
            .columns
            .iter()
            .map(|col| ColumnData::new(&col.column_type, col.nullable))
            .collect();
        Self {
            schema: schema.clone(),
            columns,
            row_count: 0,
            flush_threshold,
        }
    }

    /// Number of rows currently buffered.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Set the row count that triggers a flush.
    pub fn set_flush_threshold(&mut self, threshold: usize) {
        self.flush_threshold = threshold.max(1);
    }

    /// Whether the memtable has reached its flush threshold.
    pub fn should_flush(&self) -> bool {
        self.row_count >= self.flush_threshold
    }

    /// Row count at which [`Self::should_flush`] turns true.
    pub fn flush_threshold(&self) -> usize {
        self.flush_threshold
    }

    /// Whether the memtable is empty.
    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }

    /// Access the schema.
    pub fn schema(&self) -> &ColumnarSchema {
        &self.schema
    }

    /// Access the raw column data (for the segment writer).
    pub fn columns(&self) -> &[ColumnData] {
        &self.columns
    }

    /// Reconstruct a memtable directly from already-validated column data.
    ///
    /// Used by `MutationEngine::from_snapshot` to restore a memtable from a
    /// backup without re-running per-row validation. The caller must guarantee
    /// that `columns` is parallel to `schema.columns` and that every column
    /// contains exactly `row_count` rows. The flush threshold is set to the
    /// default value.
    pub(crate) fn from_raw_columns(
        schema: &ColumnarSchema,
        columns: Vec<ColumnData>,
        row_count: usize,
    ) -> Self {
        Self {
            schema: schema.clone(),
            columns,
            row_count,
            flush_threshold: DEFAULT_FLUSH_THRESHOLD,
        }
    }

    /// Append `def`, a column `ALTER ... ADD COLUMN` added, to the schema.
    ///
    /// Every buffered row takes the column's backfill, or NULL when it has
    /// none: the value the row reads once it is flushed to a segment that
    /// predates the column. The schema version rises to the column's
    /// `added_at_version`. A column the schema already holds is an error.
    pub fn add_backfilled_column(
        &mut self,
        def: ColumnDef,
    ) -> Result<(), crate::error::ColumnarError> {
        self.add_backfilled_columns(std::slice::from_ref(&def))
    }

    /// Append `defs`, columns `ALTER ... ADD COLUMN` added, to the schema.
    ///
    /// Every buffered row takes each column's backfill, or NULL when it has
    /// none. All columns are validated and built before any mutation, so an
    /// error leaves the memtable schema and columns unchanged.
    pub fn add_backfilled_columns(
        &mut self,
        defs: &[ColumnDef],
    ) -> Result<(), crate::error::ColumnarError> {
        let mut seen: std::collections::HashSet<&str> = self
            .schema
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        let mut prepared = Vec::with_capacity(defs.len());
        for def in defs {
            if !seen.insert(def.name.as_str()) {
                return Err(crate::error::ColumnarError::SchemaNotExtended {
                    collection: String::new(),
                    reason: format!("column '{}' is already in the memtable schema", def.name),
                });
            }
            let value = crate::reader::backfill_of(def)?;
            crate::reader::check_backfill_for_column(def, &value)?;
            let mut col = ColumnData::new(&def.column_type, def.nullable);
            for _ in 0..self.row_count {
                col.push(&value, &def.name, &def.column_type)?;
            }
            prepared.push((def, col));
        }
        for (def, col) in prepared {
            self.columns.push(col);
            self.schema.version = self.schema.version.max(def.added_at_version);
            self.schema.columns.push(def.clone());
        }
        Ok(())
    }

    /// Take the `added_at_version` and backfill of every column of `schema`
    /// this memtable's schema holds under the same name. No stored cell
    /// changes.
    pub(crate) fn adopt_column_metadata(&mut self, schema: &ColumnarSchema) {
        for column in &mut self.schema.columns {
            if let Some(def) = schema.columns.iter().find(|d| d.name == column.name) {
                column.added_at_version = def.added_at_version;
                column.backfill = def.backfill.clone();
            }
        }
        self.schema.version = self.schema.version.max(schema.version);
    }

    /// Add a new column to the schema, backfilling existing rows with nulls/defaults.
    pub fn add_column(&mut self, name: String, column_type: ColumnType, nullable: bool) {
        if self.schema.columns.iter().any(|c| c.name == name) {
            return;
        }

        let existing_rows = self.row_count;
        let mut col = ColumnData::new(&column_type, nullable);
        if existing_rows > 0 {
            col.backfill_nulls(existing_rows);
        }

        self.columns.push(col);
        let col_def = if nullable {
            ColumnDef::nullable(name, column_type)
        } else {
            ColumnDef::required(name, column_type)
        };
        self.schema.columns.push(col_def);
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnBackfill, ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::value::Value;

    use super::*;
    use crate::error::ColumnarError;

    fn single_col_memtable() -> ColumnarMemtable {
        let schema =
            ColumnarSchema::new(vec![ColumnDef::required("id", ColumnType::Int64)]).expect("valid");
        let mut mt = ColumnarMemtable::new(&schema);
        mt.append_row(&[Value::Integer(1)]).expect("append");
        mt
    }

    #[test]
    fn add_backfilled_column_rejects_non_nullable_without_backfill() {
        let mut mt = single_col_memtable();
        let err = mt
            .add_backfilled_column(ColumnDef::required("x", ColumnType::Int64))
            .unwrap_err();
        assert!(matches!(err, ColumnarError::NullViolation(ref col) if col == "x"));
        assert_eq!(mt.columns().len(), 1);
        assert_eq!(mt.schema().columns.len(), 1);
    }

    #[test]
    fn add_backfilled_column_allows_non_nullable_with_backfill() {
        let mut mt = single_col_memtable();
        let mut col = ColumnDef::required("x", ColumnType::Int64);
        col.backfill =
            Some(ColumnBackfill::from_value(&Value::Integer(42)).expect("encodes backfill"));
        mt.add_backfilled_column(col).expect("add backfilled");
        assert_eq!(mt.columns().len(), 2);
        assert_eq!(mt.schema().columns.len(), 2);
        let row = mt.get_row(0).expect("read").expect("row 0");
        assert_eq!(row[1], Value::Integer(42));
    }

    #[test]
    fn check_backfill_rejects_non_nullable_without_backfill() {
        let err = crate::reader::check_backfill(&ColumnDef::required("x", ColumnType::Int64))
            .unwrap_err();
        assert!(matches!(err, ColumnarError::NullViolation(ref col) if col == "x"));
    }
}
