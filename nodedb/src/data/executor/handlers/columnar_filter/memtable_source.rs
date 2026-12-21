//! `ColumnarSource` adapter for the in-memory memtable.

use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnType, ColumnarMemtable};
use nodedb_types::timeseries::SymbolDictionary;

use super::source::ColumnarSource;

/// Adapter for in-memory memtable.
impl ColumnarSource for ColumnarMemtable {
    fn resolve_column(&self, name: &str) -> Option<(usize, ColumnType, &ColumnData)> {
        let schema = self.schema();
        let pos = schema.columns.iter().position(|(n, _)| n == name)?;
        let (_, ty) = &schema.columns[pos];
        Some((pos, *ty, self.column(pos)))
    }

    fn symbol_dict(&self, col_idx: usize) -> Option<&SymbolDictionary> {
        ColumnarMemtable::symbol_dict(self, col_idx)
    }
}

#[cfg(test)]
#[path = "memtable_source_tests.rs"]
mod tests;
