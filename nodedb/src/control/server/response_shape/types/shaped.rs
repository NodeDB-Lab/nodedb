// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral shaped row set: typed cells keyed by column.

use std::collections::BTreeMap;

use nodedb_types::Value;

/// Protocol-neutral SQL column type, mapped to each entrypoint's own wire
/// type. One variant per pgwire field-builder, so the mapping is lossless.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DdlColType {
    #[default]
    Text,
    Int8,
    Int4,
    Int2,
    Float8,
    Float4,
    Bool,
    Bytea,
    Json,
    Jsonb,
    Timestamp,
    Timestamptz,
    Varchar,
    Float4Array,
    Float8Array,
    Numeric,
    Uuid,
}

/// One shaped row: typed cells keyed by [`ShapedRows::cell_keys`].
///
/// A `BTreeMap` iterates in sorted key order, which is the order column
/// derivation reads a row's keys in.
pub type ShapedRow = BTreeMap<String, Value>;

/// Protocol-neutral shaped row set: columns + row objects + an optional
/// client-facing notice.
#[derive(Debug, Clone)]
pub struct ShapedRows {
    pub columns: Vec<String>,
    /// Per-column SQL type, parallel to `columns`. Only pgwire consumes this
    /// (RowDescription OIDs); `Text` when the source type is unknown.
    pub column_types: Vec<DdlColType>,
    /// One map per row, keyed by [`ShapedRows::cell_keys`] not `columns` —
    /// SQL output names may repeat and a map can't hold two cells per key.
    pub rows: Vec<ShapedRow>,
    pub notice: Option<String>,
}

impl ShapedRows {
    /// Build a `column_types` vec of `n` `Text` entries, for non-DDL sites
    /// whose consumers ignore column types.
    pub fn text_types(n: usize) -> Vec<DdlColType> {
        vec![DdlColType::Text; n]
    }

    /// A result set from typed rows, with one catalog type per column and no
    /// notice.
    pub fn from_rows(
        columns: Vec<String>,
        column_types: Vec<DdlColType>,
        rows: Vec<ShapedRow>,
    ) -> Self {
        Self {
            columns,
            column_types,
            rows,
            notice: None,
        }
    }

    /// A result set from decoded JSON rows, with one catalog type per column
    /// and no notice. Each JSON cell becomes the matching [`Value`]: a JSON
    /// string is a `Value::String`, never parsed further.
    pub fn from_json_rows(
        columns: Vec<String>,
        column_types: Vec<DdlColType>,
        rows: Vec<serde_json::Map<String, serde_json::Value>>,
    ) -> Self {
        let rows = rows
            .into_iter()
            .map(|row| json_row_to_shaped(row, &columns, &column_types))
            .collect();
        Self::from_rows(columns, column_types, rows)
    }

    /// A result set whose every column is `Text`: the shape a DDL or
    /// inspection statement answers with. The type list is sized from
    /// `columns`, so the two cannot disagree.
    pub fn text_rows(
        columns: Vec<String>,
        rows: Vec<serde_json::Map<String, serde_json::Value>>,
    ) -> Self {
        let column_types = Self::text_types(columns.len());
        Self::from_json_rows(columns, column_types, rows)
    }

    /// Attach a client-facing notice.
    pub fn with_notice(mut self, notice: impl Into<String>) -> Self {
        self.notice = Some(notice.into());
        self
    }

    /// Fold another shaped result into this one so N tasks answer with ONE result
    /// set — some drivers reject multiple result sets. Columns are the union of
    /// every contributor's; rows read by key so a missing column encodes NULL.
    pub fn append(&mut self, other: ShapedRows) {
        if self.notice.is_none() {
            self.notice = other.notice;
        }
        if self.columns.is_empty() {
            self.columns = other.columns;
            self.column_types = other.column_types;
            self.rows.extend(other.rows);
            return;
        }
        for (index, name) in other.columns.iter().enumerate() {
            if self.columns.iter().any(|existing| existing == name) {
                continue;
            }
            self.columns.push(name.clone());
            self.column_types
                .push(other.column_types.get(index).copied().unwrap_or_default());
        }
        self.rows.extend(other.rows);
    }

    /// Per-column keys for reading cells out of [`ShapedRows::rows`]. Identical
    /// to `columns` unless names collide, then later duplicates take a `_<n>` suffix
    /// — visible in HTTP JSON, but pgwire/native stay positional.
    pub fn cell_keys(&self) -> Vec<String> {
        crate::control::server::response_shape::project::cell_keys(&self.columns)
    }
}

/// Convert one JSON row map to a typed row, cell by cell.
fn json_row_to_shaped(
    row: serde_json::Map<String, serde_json::Value>,
    columns: &[String],
    column_types: &[DdlColType],
) -> ShapedRow {
    row.into_iter()
        .map(|(k, v)| {
            let declared = columns
                .iter()
                .position(|c| *c == k)
                .and_then(|i| column_types.get(i))
                .copied();
            (k, Value::from(coerce_declared(v, declared)))
        })
        .collect()
}

/// A JSON string cell in a column declared integer or float becomes that
/// number, so the cell agrees with the type the client was told. A binary
/// result format refuses a text cell in a numeric column. A string that does
/// not parse stays text, and the encoder refuses it by name.
fn coerce_declared(value: serde_json::Value, declared: Option<DdlColType>) -> serde_json::Value {
    let (serde_json::Value::String(text), Some(ty)) = (&value, declared) else {
        return value;
    };
    let text = text.trim();
    let number = match ty {
        DdlColType::Int8 | DdlColType::Int4 | DdlColType::Int2 => {
            text.parse::<i64>().ok().map(serde_json::Value::from)
        }
        DdlColType::Float8 | DdlColType::Float4 => text
            .parse::<f64>()
            .ok()
            .and_then(serde_json::Number::from_f64)
            .map(serde_json::Value::Number),
        _ => None,
    };
    number.unwrap_or(value)
}

#[cfg(test)]
#[path = "shaped_tests.rs"]
mod tests;
