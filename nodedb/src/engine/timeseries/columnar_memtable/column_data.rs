// SPDX-License-Identifier: BUSL-1.1

//! Column storage of the columnar timeseries memtable.

use nodedb_types::columnar::schema::{TS_AUDIT_COLUMNS, TS_SERIES};

use super::cells::Cells;
use super::types::{ColumnType, NULL_SYMBOL_ID};

/// A single column of data in the memtable.
///
/// Every variant holds SQL NULL apart from every value of its type.
/// [`ColumnData::is_null`] answers whether a cell is NULL.
#[derive(Debug)]
pub enum ColumnData {
    /// Milliseconds since the epoch.
    Timestamp(Cells<i64>),
    Float64(Cells<f64>),
    Int64(Cells<i64>),
    /// Dictionary ids. [`NULL_SYMBOL_ID`] is a NULL cell.
    Symbol(Vec<u32>),
    /// Dictionary-encoded string column for low-cardinality tags.
    ///
    /// Predicates operate on compact integer IDs rather than string bytes —
    /// an `O(dict_size * string_len + N)` win over `O(N * string_len)`.
    DictEncoded {
        /// Row-level symbol IDs (index into `dictionary`).
        ids: Vec<u32>,
        /// ID → string value.
        dictionary: Vec<String>,
        /// Reverse lookup: string → ID.
        reverse: std::collections::HashMap<String, u32>,
        /// Validity bitmap: false = null row.
        valid: Vec<bool>,
    },
    /// Exact decimals. `None` is a NULL cell.
    Decimal(Vec<Option<rust_decimal::Decimal>>),
    /// UUIDs as their 16 bytes. `None` is a NULL cell.
    Uuid(Vec<Option<[u8; 16]>>),
    /// Booleans. `None` is a NULL cell.
    Bool(Vec<Option<bool>>),
}

/// Whether the engine itself writes column `name` in every row: the audit
/// time columns and the series id. No client names one.
pub fn is_engine_column(name: &str) -> bool {
    TS_AUDIT_COLUMNS.contains(&name) || name == TS_SERIES
}

impl ColumnData {
    pub(super) fn new(ty: ColumnType) -> Self {
        match ty {
            ColumnType::Timestamp(_) => Self::Timestamp(Cells::with_capacity(4096)),
            ColumnType::Float64 => Self::Float64(Cells::with_capacity(4096)),
            ColumnType::Int64 => Self::Int64(Cells::with_capacity(4096)),
            ColumnType::Symbol | ColumnType::Text => Self::Symbol(Vec::with_capacity(4096)),
            ColumnType::Decimal(_) => Self::Decimal(Vec::with_capacity(4096)),
            ColumnType::Uuid => Self::Uuid(Vec::with_capacity(4096)),
            ColumnType::Bool => Self::Bool(Vec::with_capacity(4096)),
        }
    }

    /// A column of `ty` holding `rows` NULL cells.
    pub fn nulls(ty: ColumnType, rows: usize) -> Self {
        match ty {
            ColumnType::Timestamp(_) => Self::Timestamp(Cells::nulls(rows)),
            ColumnType::Float64 => Self::Float64(Cells::nulls(rows)),
            ColumnType::Int64 => Self::Int64(Cells::nulls(rows)),
            ColumnType::Symbol | ColumnType::Text => Self::Symbol(vec![NULL_SYMBOL_ID; rows]),
            ColumnType::Decimal(_) => Self::Decimal(vec![None; rows]),
            ColumnType::Uuid => Self::Uuid(vec![None; rows]),
            ColumnType::Bool => Self::Bool(vec![None; rows]),
        }
    }

    /// The cells of column `name` for `rows` rows written before it existed:
    /// NULL, or `0` for a column the engine owns. The system-time cut compares
    /// `_ts_system` of every row, so an engine column never holds NULL.
    pub fn absent(name: &str, ty: ColumnType, rows: usize) -> Self {
        if ty == ColumnType::Int64 && is_engine_column(name) {
            return Self::Int64(vec![0; rows].into());
        }
        Self::nulls(ty, rows)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Timestamp(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Symbol(v) => v.len(),
            Self::DictEncoded { ids, .. } => ids.len(),
            Self::Decimal(v) => v.len(),
            Self::Uuid(v) => v.len(),
            Self::Bool(v) => v.len(),
        }
    }

    /// Whether the cell at `row` is SQL NULL. A row past the end reads as NULL.
    pub fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Timestamp(v) | Self::Int64(v) => v.get(row).flatten().is_none(),
            Self::Float64(v) => v.get(row).flatten().is_none(),
            Self::Symbol(ids) => ids.get(row).is_none_or(|id| *id == NULL_SYMBOL_ID),
            Self::DictEncoded { valid, .. } => !valid.get(row).copied().unwrap_or(false),
            Self::Decimal(v) => v.get(row).is_none_or(Option::is_none),
            Self::Uuid(v) => v.get(row).is_none_or(Option::is_none),
            Self::Bool(v) => v.get(row).is_none_or(Option::is_none),
        }
    }

    /// Remove the last row, the rollback of a partly ingested row.
    pub(super) fn pop_row(&mut self) {
        match self {
            Self::Timestamp(v) | Self::Int64(v) => v.pop(),
            Self::Float64(v) => v.pop(),
            Self::Symbol(v) => {
                v.pop();
            }
            Self::DictEncoded { ids, valid, .. } => {
                ids.pop();
                valid.pop();
            }
            Self::Decimal(v) => {
                v.pop();
            }
            Self::Uuid(v) => {
                v.pop();
            }
            Self::Bool(v) => {
                v.pop();
            }
        }
    }

    /// Keep only the first `n` rows.
    pub(super) fn truncate_rows(&mut self, n: usize) {
        match self {
            Self::Timestamp(v) | Self::Int64(v) => v.truncate(n),
            Self::Float64(v) => v.truncate(n),
            Self::Symbol(v) => v.truncate(n),
            Self::DictEncoded { ids, valid, .. } => {
                ids.truncate(n);
                valid.truncate(n);
            }
            Self::Decimal(v) => v.truncate(n),
            Self::Uuid(v) => v.truncate(n),
            Self::Bool(v) => v.truncate(n),
        }
    }

    /// Remove the first `n` rows and keep the rest.
    pub(super) fn drop_front_rows(&mut self, n: usize) {
        fn drop_front<T>(v: &mut Vec<T>, n: usize) {
            *v = v.split_off(n.min(v.len()));
        }
        match self {
            Self::Timestamp(v) | Self::Int64(v) => v.drop_front(n),
            Self::Float64(v) => v.drop_front(n),
            Self::Symbol(v) => drop_front(v, n),
            Self::DictEncoded { ids, valid, .. } => {
                drop_front(ids, n);
                drop_front(valid, n);
            }
            Self::Decimal(v) => drop_front(v, n),
            Self::Uuid(v) => drop_front(v, n),
            Self::Bool(v) => drop_front(v, n),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Approximate memory usage in bytes.
    pub(super) fn memory_bytes(&self) -> usize {
        match self {
            Self::Timestamp(v) | Self::Int64(v) => v.memory_bytes(),
            Self::Float64(v) => v.memory_bytes(),
            Self::Symbol(v) => v.capacity() * 4,
            Self::DictEncoded {
                ids,
                dictionary,
                reverse,
                valid,
            } => {
                ids.capacity() * 4
                    + dictionary.iter().map(|s| s.len() + 24).sum::<usize>()
                    + reverse.len() * 56 // rough HashMap entry cost
                    + valid.capacity()
            }
            Self::Decimal(v) => v.capacity() * std::mem::size_of::<Option<rust_decimal::Decimal>>(),
            Self::Uuid(v) => v.capacity() * std::mem::size_of::<Option<[u8; 16]>>(),
            Self::Bool(v) => v.capacity() * std::mem::size_of::<Option<bool>>(),
        }
    }

    /// Deep clone the column data.
    pub fn clone_data(&self) -> Self {
        match self {
            Self::Timestamp(v) => Self::Timestamp(v.clone()),
            Self::Float64(v) => Self::Float64(v.clone()),
            Self::Int64(v) => Self::Int64(v.clone()),
            Self::Symbol(v) => Self::Symbol(v.clone()),
            Self::DictEncoded {
                ids,
                dictionary,
                reverse,
                valid,
            } => Self::DictEncoded {
                ids: ids.clone(),
                dictionary: dictionary.clone(),
                reverse: reverse.clone(),
                valid: valid.clone(),
            },
            Self::Decimal(v) => Self::Decimal(v.clone()),
            Self::Uuid(v) => Self::Uuid(v.clone()),
            Self::Bool(v) => Self::Bool(v.clone()),
        }
    }

    /// Get timestamp column cells. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_timestamps(&self) -> &Cells<i64> {
        match self {
            Self::Timestamp(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Timestamp type mismatch is impossible"
            ),
        }
    }

    /// Get f64 column cells. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_f64(&self) -> &Cells<f64> {
        match self {
            Self::Float64(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Float64 type mismatch is impossible"
            ),
        }
    }

    /// Get i64 column cells. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_i64(&self) -> &Cells<i64> {
        match self {
            Self::Int64(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Int64 type mismatch is impossible"
            ),
        }
    }

    /// Get decimal column as slice. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_decimals(&self) -> &[Option<rust_decimal::Decimal>] {
        match self {
            Self::Decimal(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Decimal type mismatch is impossible"
            ),
        }
    }

    /// Get UUID column as slice. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_uuids(&self) -> &[Option<[u8; 16]>] {
        match self {
            Self::Uuid(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Uuid type mismatch is impossible"
            ),
        }
    }

    /// Get boolean column as slice. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_bools(&self) -> &[Option<bool>] {
        match self {
            Self::Bool(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Bool type mismatch is impossible"
            ),
        }
    }

    /// Get symbol column as slice. Type mismatch is unreachable in correct usage.
    pub(crate) fn as_symbols(&self) -> &[u32] {
        match self {
            Self::Symbol(v) => v,
            _ => unreachable!(
                "invariant: ColumnarMemtable columns are constructed by ColumnData::new(ty) keyed to schema; Symbol type mismatch is impossible"
            ),
        }
    }
}
