// SPDX-License-Identifier: BUSL-1.1

//! The declared shape of a timeseries collection, as seen by the Data Plane.
//!
//! A timeseries collection's storage layout comes from its DDL: the column
//! list in declaration order, and the designated `TIME_KEY` column that
//! becomes the memtable's timestamp column. Both travel from the catalog to
//! every core on `DocumentOp::Register` (live DDL and boot rehydration alike)
//! and land in `doc_configs`.
//!
//! Every path that needs to know which column carries the collection's time
//! reads [`CoreLoop::declared_ts_time_key`]. None may guess it from a column
//! name: a user is free to call the time key `ts`, `captured_at`, or
//! `reading_moment`, and free to have an ordinary column called `timestamp`.
//!
//! Collections ingested over the raw ILP protocol have no DDL at all — for
//! those the schema is still inferred from the first batch, with the ILP
//! line's own timestamp as the time column.

use nodedb_physical::physical_plan::TimeseriesSchema;
use nodedb_types::InstantKind;

use crate::engine::timeseries::columnar_memtable::{ColumnType, ColumnarSchema, TimeKind};
use crate::engine::timeseries::declared_cell::{declared_cell, is_declared_exact};
use crate::engine::timeseries::declared_type::memtable_column_type;
use crate::engine::timeseries::ilp::IlpLine;
use crate::types::{DatabaseId, TenantId};

use super::state::CoreLoop;

/// The name schema inference gives the designated time column when a
/// measurement arrives with no DDL behind it (raw ILP protocol ingest).
pub(in crate::data::executor) const INFERRED_TIME_COLUMN: &str = "timestamp";

impl CoreLoop {
    /// The declared timeseries shape for a collection, or `None` when the
    /// collection is not a timeseries collection (or predates registration).
    pub(in crate::data::executor) fn declared_timeseries(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> Option<&TimeseriesSchema> {
        let key = (database_id, tid, collection.to_string());
        self.doc_configs
            .get(&key)
            .and_then(|c| c.timeseries.as_deref())
    }

    /// The declared `TIME_KEY` column name for a timeseries collection.
    pub(in crate::data::executor) fn declared_ts_time_key(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> Option<&str> {
        self.declared_timeseries(database_id, tid, collection)
            .map(|ts| ts.time_key.as_str())
    }

    /// The name of the column that carries this collection's time.
    ///
    /// The DDL-declared `TIME_KEY` when there is one. A measurement ingested
    /// over the raw ILP protocol has no declaration, so its schema was
    /// inferred — the resident memtable's own designated column is then the
    /// authority, and `INFERRED_TIME_COLUMN` is the name inference assigns
    /// before any memtable exists.
    pub(in crate::data::executor) fn ts_time_column(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> String {
        if let Some(declared) = self.declared_ts_time_key(database_id, tid, collection) {
            return declared.to_string();
        }
        let key = (database_id, tid, collection.to_string());
        self.columnar_memtables
            .get(&key)
            .and_then(|mt| {
                let schema = mt.schema();
                schema
                    .columns
                    .get(schema.timestamp_idx)
                    .map(|(name, _)| name.clone())
            })
            .unwrap_or_else(|| INFERRED_TIME_COLUMN.to_string())
    }

    /// Build the memtable schema a timeseries collection declared.
    ///
    /// Columns keep their declared order and the time key keeps its declared
    /// position, so `SELECT *` projects exactly what the user wrote. Returns
    /// `None` when the collection has no declared shape, or when the catalog
    /// record is inconsistent (time key absent from the column list) — the
    /// caller then falls back to inference rather than building a memtable
    /// with no timestamp column.
    pub(in crate::data::executor) fn declared_ts_memtable_schema(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> Option<ColumnarSchema> {
        let declared = self.declared_timeseries(database_id, tid, collection)?;
        let timestamp_idx = declared.time_key_index()?;
        // A column an open transaction added is not part of the memtable
        // until its COMMIT: a ROLLBACK cannot take it out of one. The ALTER
        // appends it after the time key, so the time key keeps its index.
        let key = (database_id, tid, collection.to_string());
        let pending = self.doc_configs.get(&key).and_then(|c| c.pending.as_ref());
        let columns: Vec<(String, ColumnType)> = declared
            .columns
            .iter()
            .enumerate()
            .filter(|(_, (name, _))| !pending.is_some_and(|p| p.holds(name)))
            .map(|(i, (name, type_str))| {
                (
                    name.clone(),
                    memtable_column_type(type_str, i == timestamp_idx),
                )
            })
            .collect();
        Some(ColumnarSchema {
            codecs: vec![nodedb_codec::ColumnCodec::Auto; columns.len()],
            columns,
            timestamp_idx,
        })
    }

    /// Run `f` against the memtable schema that types this collection's
    /// columns: the resident memtable's when one exists, else the declared
    /// one. A memtable is created on first ingest, so a node serving only
    /// flushed partitions after a restart has none, and the declared shape
    /// is the same schema that memtable would have been built from. `None`
    /// when the collection has neither.
    fn with_ts_schema<R>(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        f: impl FnOnce(&ColumnarSchema) -> R,
    ) -> Option<R> {
        let key = (database_id, tid, collection.to_string());
        if let Some(memtable) = self.columnar_memtables.get(&key) {
            return Some(f(memtable.schema()));
        }
        self.declared_ts_memtable_schema(database_id, tid, collection)
            .map(|schema| f(&schema))
    }

    /// How each named GROUP BY column of a timeseries collection renders.
    ///
    /// A grouped column must carry the type it carries ungrouped, so this
    /// answers from the memtable schema, whose column types carry the time
    /// kind. A column absent from the schema, or a collection with no schema
    /// at all, renders as text.
    pub(in crate::data::executor) fn ts_group_key_kinds(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        group_by: &[String],
    ) -> Vec<TsGroupKeyKind> {
        // A column an open transaction added is in no memtable schema. Its
        // declaration gives the type it renders with.
        let declared = self.declared_timeseries(database_id, tid, collection);
        self.with_ts_schema(database_id, tid, collection, |schema| {
            group_by
                .iter()
                .map(|name| {
                    schema
                        .columns
                        .iter()
                        .find(|(c, _)| c == name)
                        .map(|(_, ty)| *ty)
                        .or_else(|| {
                            declared?
                                .columns
                                .iter()
                                .find(|(c, _)| c == name)
                                .map(|(_, type_str)| memtable_column_type(type_str, false))
                        })
                        .map(kind_of_storage)
                        .unwrap_or(TsGroupKeyKind::Text)
                })
                .collect()
        })
        .unwrap_or_else(|| vec![TsGroupKeyKind::Text; group_by.len()])
    }

    /// The time kind of a timeseries collection's designated time column.
    ///
    /// A `time_bucket` result is derived from that column and renders with
    /// its kind: a declared `TIMESTAMP` key yields an instant, a `BIGINT`
    /// key yields the integer stored. A collection with no schema, or a
    /// schema whose time index is out of range, renders as `Millis`.
    pub(in crate::data::executor) fn ts_time_key_kind(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> TimeKind {
        self.with_ts_schema(database_id, tid, collection, |schema| {
            match schema.columns.get(schema.timestamp_idx) {
                Some((_, ColumnType::Timestamp(kind))) => *kind,
                Some((
                    _,
                    ColumnType::Int64
                    | ColumnType::Float64
                    | ColumnType::Symbol
                    | ColumnType::Text
                    | ColumnType::Decimal(_)
                    | ColumnType::Uuid
                    | ColumnType::Bool,
                ))
                | None => TimeKind::Millis,
            }
        })
        .unwrap_or(TimeKind::Millis)
    }

    /// The declared TEXT, SYMBOL, DECIMAL, UUID and BOOLEAN columns of a
    /// timeseries collection, as `(column, memtable type)`. Text bound for one
    /// of them is read as sent, never as a number. A column an open
    /// transaction added is declared, so it is listed. Empty for a collection
    /// with no declared shape: an ILP-inferred measurement keeps the types
    /// inference gives it.
    pub(in crate::data::executor) fn declared_ts_exact_columns(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
    ) -> Vec<(String, ColumnType)> {
        let Some(declared) = self.declared_timeseries(database_id, tid, collection) else {
            return Vec::new();
        };
        let Some(timestamp_idx) = declared.time_key_index() else {
            return Vec::new();
        };
        declared
            .columns
            .iter()
            .enumerate()
            .map(|(i, (name, type_str))| {
                (
                    name.clone(),
                    memtable_column_type(type_str, i == timestamp_idx),
                )
            })
            .filter(|(_, ty)| {
                matches!(ty, ColumnType::Symbol | ColumnType::Text) || is_declared_exact(*ty)
            })
            .collect()
    }

    /// Refuse a batch whose lines carry a value a declared DECIMAL, UUID or
    /// BOOLEAN column does not take, before any row of it is stored.
    ///
    /// The refusal names the column and the value: text that does not parse
    /// is `22P02` (invalid text representation) and a field of the wrong kind
    /// is `42804` (datatype mismatch). A collection with no declared shape
    /// keeps its inferred types and is never refused here.
    pub(in crate::data::executor) fn admit_declared_ts_values(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        lines: &[IlpLine<'_>],
    ) -> crate::Result<()> {
        let exact = self.declared_ts_exact_columns(database_id, tid, collection);
        if exact.is_empty() {
            return Ok(());
        }
        for line in lines {
            for (key, value) in &line.fields {
                if let Some((column, ty)) = exact.iter().find(|(name, _)| name == key.as_ref()) {
                    declared_cell(column, *ty, value)?;
                }
            }
            // A TEXT or SYMBOL column takes a tag. No other listed column
            // does.
            if let Some((key, _)) = line.tags.iter().find(|(key, _)| {
                exact
                    .iter()
                    .any(|(name, ty)| is_declared_exact(*ty) && name == key.as_ref())
            }) {
                return Err(crate::Error::DatatypeMismatch {
                    detail: format!(
                        "column '{key}': a tag cannot be stored in a DECIMAL, UUID or BOOLEAN \
                         column"
                    ),
                });
            }
        }
        Ok(())
    }
}

/// How one grouped timeseries column renders in an aggregate result row.
///
/// The grouped scan reduces every key to a string, so emission has to put the
/// column's own type back. The variants name the shapes a stored
/// timeseries column can take on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::data::executor) enum TsGroupKeyKind {
    /// A declared `TIMESTAMP` / `TIMESTAMPTZ` column: a typed instant.
    Instant(InstantKind),
    /// An integer column, including a `BIGINT TIME_KEY`, in its stored unit.
    Integer,
    /// A floating-point column.
    Float,
    /// An exact decimal column.
    Decimal,
    /// A UUID column.
    Uuid,
    /// A boolean column.
    Bool,
    /// A symbol tag or a text field, both dictionary strings.
    Text,
}

/// The wire shape a memtable storage type renders as.
///
/// A time column answers from its own kind: an instant renders as one, a
/// `Millis` column (a `BIGINT` time key or the system-time column) renders
/// as the number storage holds.
fn kind_of_storage(storage: ColumnType) -> TsGroupKeyKind {
    match storage {
        ColumnType::Timestamp(TimeKind::Instant(kind)) => TsGroupKeyKind::Instant(kind),
        ColumnType::Int64 | ColumnType::Timestamp(TimeKind::Millis) => TsGroupKeyKind::Integer,
        ColumnType::Float64 => TsGroupKeyKind::Float,
        ColumnType::Symbol | ColumnType::Text => TsGroupKeyKind::Text,
        ColumnType::Decimal(_) => TsGroupKeyKind::Decimal,
        ColumnType::Uuid => TsGroupKeyKind::Uuid,
        ColumnType::Bool => TsGroupKeyKind::Bool,
    }
}

#[cfg(test)]
#[path = "ts_declared_schema_tests.rs"]
mod tests;
