// SPDX-License-Identifier: Apache-2.0

//! Strict document and columnar schemas with shared operations trait.

use serde::{Deserialize, Serialize};

use super::column_def::ColumnDef;
use crate::columnar::ColumnType;

/// Shared schema operations (eliminates duplication between Strict and Columnar).
pub trait SchemaOps {
    fn columns(&self) -> &[ColumnDef];

    fn column_index(&self, name: &str) -> Option<usize> {
        self.columns().iter().position(|c| c.name == name)
    }

    fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.columns().iter().find(|c| c.name == name)
    }

    fn primary_key_columns(&self) -> Vec<&ColumnDef> {
        self.columns().iter().filter(|c| c.primary_key).collect()
    }

    fn len(&self) -> usize {
        self.columns().len()
    }

    fn is_empty(&self) -> bool {
        self.columns().is_empty()
    }
}

/// Schema for a strict document collection (Binary Tuple serialization).
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct StrictSchema {
    pub columns: Vec<ColumnDef>,
    pub version: u32,
    /// Columns that were removed via `ALTER DROP COLUMN`. Retained so the
    /// reader can reconstruct the physical layout of tuples written before
    /// the drop.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dropped_columns: Vec<DroppedColumn>,
    /// When true, the tuple reserves fixed-Int64 slots 0/1/2 for
    /// `__system_from_ms`, `__valid_from_ms`, `__valid_until_ms`. These
    /// columns are prepended by `StrictSchema::new_bitemporal` and appear
    /// in `columns` like any other field; the flag preserves the intent
    /// across catalog round-trips.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bitemporal: bool,
}

/// Tombstone for a column removed by `ALTER DROP COLUMN`.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct DroppedColumn {
    /// The full column definition at time of drop.
    pub def: ColumnDef,
    /// The column's position in the column list before it was removed.
    pub position: usize,
    /// The schema version at which the column was dropped.
    pub dropped_at_version: u32,
}

/// Schema for a columnar collection (compressed segment files).
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ColumnarSchema {
    pub columns: Vec<ColumnDef>,
    pub version: u32,
}

/// Reserved strict-tuple column names for bitemporal collections. Stored
/// in fixed Int64 slots 0/1/2 so the decoder can extract them via a
/// constant-offset jump. Slot 0 holds the host engine's system-time key:
/// Origin stores the system-time ordinal there, not milliseconds.
pub const BITEMPORAL_SYSTEM_FROM: &str = "__system_from_ms";
pub const BITEMPORAL_VALID_FROM: &str = "__valid_from_ms";
pub const BITEMPORAL_VALID_UNTIL: &str = "__valid_until_ms";

/// All reserved bitemporal column names, in slot order (0, 1, 2).
pub const BITEMPORAL_RESERVED_COLUMNS: [&str; 3] = [
    BITEMPORAL_SYSTEM_FROM,
    BITEMPORAL_VALID_FROM,
    BITEMPORAL_VALID_UNTIL,
];

/// Canonical user-facing audit temporal column names, uniform across every
/// engine. An `AS OF SYSTEM TIME NULL` (all-versions / audit-log) scan surfaces
/// each row's real stored temporal data under these three synthetic columns —
/// `_ts_system` (system-time of the version), `_ts_valid_from` /
/// `_ts_valid_until` (the row's valid-time interval, raw i64 sentinels
/// `i64::MIN` / `i64::MAX` when unbounded). Columnar/timeseries and both
/// Document engines emit the identical triple.
pub const TS_SYSTEM: &str = "_ts_system";
pub const TS_VALID_FROM: &str = "_ts_valid_from";
pub const TS_VALID_UNTIL: &str = "_ts_valid_until";

/// The three audit temporal column names. The server owns them on every
/// engine, so no client write names one.
pub const TS_AUDIT_COLUMNS: [&str; 3] = [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL];

/// The series id of a timeseries row: the id the collection's series
/// catalog gave the row's metric and tags at ingest. Every timeseries row
/// stores it, so a flushed row names its series without its metric. It is
/// the engine's own column and never reaches a reader.
pub const TS_SERIES: &str = "_ts_series";

/// Single source of truth for "is this a reserved internal strict-tuple
/// bitemporal column that must be hidden from user-facing projections
/// (`SELECT *`, JSON/msgpack decode boundaries, etc.)". Covers the
/// strict-tuple triple (`__system_from_ms`, `__valid_from_ms`,
/// `__valid_until_ms`) that `StrictSchema::new_bitemporal` prepends into the
/// physical schema. Callers should replace ad-hoc per-site string checks with
/// this predicate. (The columnar/timeseries `_ts_*` columns are handled by
/// those engines' own read paths and, for audit queries, are the intended
/// output — they are deliberately NOT hidden here.)
pub fn is_reserved_bitemporal_column(name: &str) -> bool {
    BITEMPORAL_RESERVED_COLUMNS.contains(&name)
}

/// Schema validation errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SchemaError {
    #[error("schema must have at least one column")]
    Empty,
    #[error("duplicate column name: '{0}'")]
    DuplicateColumn(String),
    #[error("VECTOR dimension must be positive, got 0 for column '{0}'")]
    ZeroVectorDim(String),
    #[error("primary key column '{0}' must be NOT NULL")]
    NullablePrimaryKey(String),
    #[error("column name '{0}' is reserved for bitemporal collections")]
    ReservedColumnName(String),
    #[error("added column '{0}' has a different type than the schema column of that name")]
    AddedColumnTypeMismatch(String),
}

fn validate_columns(columns: &[ColumnDef]) -> Result<(), SchemaError> {
    if columns.is_empty() {
        return Err(SchemaError::Empty);
    }
    let mut seen = std::collections::HashSet::with_capacity(columns.len());
    for col in columns {
        if !seen.insert(&col.name) {
            return Err(SchemaError::DuplicateColumn(col.name.clone()));
        }
        if col.primary_key && col.nullable {
            return Err(SchemaError::NullablePrimaryKey(col.name.clone()));
        }
        if let ColumnType::Vector(0) = col.column_type {
            return Err(SchemaError::ZeroVectorDim(col.name.clone()));
        }
    }
    Ok(())
}

impl SchemaOps for StrictSchema {
    fn columns(&self) -> &[ColumnDef] {
        &self.columns
    }
}

impl SchemaOps for ColumnarSchema {
    fn columns(&self) -> &[ColumnDef] {
        &self.columns
    }
}

impl StrictSchema {
    pub fn new(columns: Vec<ColumnDef>) -> Result<Self, SchemaError> {
        for col in &columns {
            if BITEMPORAL_RESERVED_COLUMNS.contains(&col.name.as_str()) {
                return Err(SchemaError::ReservedColumnName(col.name.clone()));
            }
        }
        validate_columns(&columns)?;
        Ok(Self {
            columns,
            version: 1,
            dropped_columns: Vec::new(),
            bitemporal: false,
        })
    }

    /// Build a schema for a bitemporal strict collection. Prepends three
    /// reserved Int64 columns (`__system_from_ms`, `__valid_from_ms`,
    /// `__valid_until_ms`) at positions 0/1/2 so the tuple decoder can
    /// extract them via fixed-offset jump. User columns are rejected if
    /// any collides with a reserved name.
    pub fn new_bitemporal(user_columns: Vec<ColumnDef>) -> Result<Self, SchemaError> {
        for col in &user_columns {
            if BITEMPORAL_RESERVED_COLUMNS.contains(&col.name.as_str()) {
                return Err(SchemaError::ReservedColumnName(col.name.clone()));
            }
        }
        let mut columns = Vec::with_capacity(3 + user_columns.len());
        columns.push(ColumnDef::required(
            BITEMPORAL_SYSTEM_FROM,
            ColumnType::Int64,
        ));
        columns.push(ColumnDef::required(
            BITEMPORAL_VALID_FROM,
            ColumnType::Int64,
        ));
        columns.push(ColumnDef::required(
            BITEMPORAL_VALID_UNTIL,
            ColumnType::Int64,
        ));
        columns.extend(user_columns);
        validate_columns(&columns)?;
        Ok(Self {
            columns,
            version: 1,
            dropped_columns: Vec::new(),
            bitemporal: true,
        })
    }

    /// Count of variable-length columns (determines offset table size).
    pub fn variable_column_count(&self) -> usize {
        self.columns
            .iter()
            .filter(|c| c.column_type.is_variable_length())
            .count()
    }

    /// Total fixed-field byte size (for Binary Tuple layout computation).
    pub fn fixed_fields_size(&self) -> usize {
        self.columns
            .iter()
            .filter_map(|c| c.column_type.fixed_size())
            .sum()
    }

    /// Null bitmap size in bytes.
    pub fn null_bitmap_size(&self) -> usize {
        self.columns.len().div_ceil(8)
    }

    /// Build a sub-schema matching the physical layout of tuples written at
    /// the given version. Columns added after `version` are excluded;
    /// columns dropped after `version` are re-inserted at their original
    /// positions.
    pub fn schema_for_version(&self, version: u32) -> StrictSchema {
        // A drop records the position the column held in the list of that
        // moment. Undoing the drops from the latest to the earliest rebuilds
        // each of those lists before its position is used.
        let mut later_drops: Vec<&DroppedColumn> = self
            .dropped_columns
            .iter()
            .filter(|dc| dc.dropped_at_version > version)
            .collect();
        later_drops.sort_by_key(|dc| std::cmp::Reverse(dc.dropped_at_version));
        let mut cols = self.columns.clone();
        for dc in later_drops {
            let pos = dc.position.min(cols.len());
            cols.insert(pos, dc.def.clone());
        }
        // A column added after `version` stays until here, because later
        // positions count it.
        cols.retain(|c| c.added_at_version <= version);

        StrictSchema {
            version,
            columns: cols,
            dropped_columns: Vec::new(),
            bitemporal: self.bitemporal,
        }
    }

    /// Parse a SQL default literal (e.g. `'n/a'`, `0`, `true`) into a `Value`.
    ///
    /// Covers the common cases produced by `ALTER ADD COLUMN ... DEFAULT ...`.
    /// Returns `Value::Null` for expressions that cannot be trivially evaluated
    /// at read time (functions, sub-queries, etc.).
    pub fn parse_default_literal(expr: &str) -> crate::value::Value {
        use crate::value::Value;

        let trimmed = expr.trim();

        // String literals: 'foo'
        if trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2 {
            return Value::String(trimmed[1..trimmed.len() - 1].replace("''", "'"));
        }

        // Boolean
        match trimmed.to_uppercase().as_str() {
            "TRUE" => return Value::Bool(true),
            "FALSE" => return Value::Bool(false),
            "NULL" => return Value::Null,
            _ => {}
        }

        // Integer
        if let Ok(i) = trimmed.parse::<i64>() {
            return Value::Integer(i);
        }

        // Float
        if let Ok(f) = trimmed.parse::<f64>() {
            return Value::Float(f);
        }

        Value::Null
    }
}

impl ColumnarSchema {
    pub fn new(columns: Vec<ColumnDef>) -> Result<Self, SchemaError> {
        validate_columns(&columns)?;
        Ok(Self {
            columns,
            version: 1,
        })
    }

    /// Whether this schema has the reserved `_ts_system` bitemporal column.
    ///
    /// Detected by column name rather than a separate flag to keep the
    /// on-disk manifest format unchanged; `_ts_system` is only inserted
    /// by `prepend_bitemporal_columns` on the write path, so its
    /// presence is a reliable bitemporal signal.
    pub fn is_bitemporal(&self) -> bool {
        self.ts_system_idx().is_some()
    }

    /// Position of the `_ts_system` column, or `None` for non-bitemporal.
    pub fn ts_system_idx(&self) -> Option<usize> {
        self.column_idx(TS_SYSTEM)
    }

    /// Position of the `_ts_valid_from` column, or `None` for
    /// non-bitemporal.
    pub fn ts_valid_from_idx(&self) -> Option<usize> {
        self.column_idx(TS_VALID_FROM)
    }

    /// Position of the `_ts_valid_until` column, or `None` for
    /// non-bitemporal.
    pub fn ts_valid_until_idx(&self) -> Option<usize> {
        self.column_idx(TS_VALID_UNTIL)
    }

    fn column_idx(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// This schema with every column `ALTER ... ADD COLUMN` added.
    ///
    /// `added` holds each added column with its `added_at_version` and its
    /// backfill. A column of the same name keeps its position and takes both.
    /// Any other added column is appended, in `added_at_version` order. The
    /// schema version is the newest `added_at_version`.
    ///
    /// `AddedColumnTypeMismatch` when a column of the same name has another
    /// type: the schema and the catalog disagree.
    pub fn with_added_columns(&self, added: &[ColumnDef]) -> Result<Self, SchemaError> {
        let mut ordered: Vec<&ColumnDef> = added.iter().collect();
        ordered.sort_by_key(|def| def.added_at_version);
        let mut schema = self.clone();
        for def in ordered {
            match schema.columns.iter_mut().find(|c| c.name == def.name) {
                Some(existing) if existing.column_type != def.column_type => {
                    return Err(SchemaError::AddedColumnTypeMismatch(def.name.clone()));
                }
                Some(existing) => {
                    existing.added_at_version = def.added_at_version;
                    existing.backfill = def.backfill.clone();
                }
                None => schema.columns.push(def.clone()),
            }
            schema.version = schema.version.max(def.added_at_version);
        }
        Ok(schema)
    }
}
