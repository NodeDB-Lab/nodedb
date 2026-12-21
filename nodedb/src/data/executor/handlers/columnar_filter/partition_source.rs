//! `ColumnarSource` adapter for sealed partition data read from disk.

use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnType};
use nodedb_types::timeseries::SymbolDictionary;

use super::source::ColumnarSource;

/// Adapter for sealed partition data read from disk.
pub(crate) struct PartitionColumns<'a> {
    pub schema: &'a [(String, ColumnType)],
    pub columns: &'a [Option<ColumnData>],
    pub sym_dicts: &'a std::collections::HashMap<usize, SymbolDictionary>,
}

impl ColumnarSource for PartitionColumns<'_> {
    fn resolve_column(&self, name: &str) -> Option<(usize, ColumnType, &ColumnData)> {
        let pos = self.schema.iter().position(|(n, _)| n == name)?;
        let (_, ty) = &self.schema[pos];
        let data = self.columns.get(pos)?.as_ref()?;
        Some((pos, *ty, data))
    }

    fn symbol_dict(&self, col_idx: usize) -> Option<&SymbolDictionary> {
        self.sym_dicts.get(&col_idx)
    }
}

#[cfg(test)]
#[path = "partition_source_tests.rs"]
mod tests;
