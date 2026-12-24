// SPDX-License-Identifier: BUSL-1.1

//! Shared Data Plane entry points for table-level `CHECK` enforcement across
//! document (strict/schemaless/CRDT), KV, columnar/spatial, timeseries, and
//! vector-primary writes.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::RowLookup;
use nodedb_types::columnar::{ColumnarSchema, StrictSchema};
use nodedb_types::{DEFAULT_IDENTITY_COLUMN, RowIdentity, Value};

use super::compiled::CompiledCheckConstraint;
use super::subquery::CheckSubqueries;
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format;
use crate::data::executor::handlers::kv::raw_body::KvRawColumn;
use crate::data::executor::handlers::returning_doc::attach_row_id;
use crate::engine::timeseries::ilp::{FieldValue, IlpLine};
use crate::types::{DatabaseId, TenantId};

const NANOS_PER_MILLI: i64 = 1_000_000;

/// What a `CHECK` reads beside the row: the CRS set and the subquery values.
#[derive(Clone, Copy)]
pub struct CheckScope<'a> {
    pub crs: &'a CrsContext<'a>,
    pub subqueries: &'a CheckSubqueries,
}

/// The column names a KV entry's row takes.
#[derive(Clone, Copy)]
pub(in crate::data::executor) struct KvRowNames<'a> {
    /// The column that holds the entry's key.
    pub(in crate::data::executor) identity_column: &'a str,
    /// The column a raw body holds.
    pub(in crate::data::executor) raw: &'a KvRawColumn,
}

/// Evaluate every compiled `CHECK` constraint against `row`.
pub fn check_constraints_on_row<R: RowLookup + ?Sized>(
    checks: &[CompiledCheckConstraint],
    row: &R,
    crs: &CrsContext<'_>,
    subqueries: &CheckSubqueries,
) -> Result<(), ErrorCode> {
    for check in checks {
        check.evaluate(row, crs, subqueries)?;
    }
    Ok(())
}

/// Zero-allocation `RowLookup` view over a columnar/spatial row slice.
struct ColumnarRowView<'a> {
    schema: &'a ColumnarSchema,
    row: &'a [Value],
}

impl RowLookup for ColumnarRowView<'_> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        let len = self.schema.columns.len().min(self.row.len());
        let idx = self.schema.columns[..len]
            .iter()
            .position(|c| c.name == field)?;
        let cell = &self.row[idx];
        if field == nodedb_types::columnar::schema::TS_SYSTEM
            && let Value::Integer(ordinal) = cell
        {
            return Some(Cow::Owned(Value::Integer(nodedb_types::ordinal_to_ms(
                *ordinal,
            ))));
        }
        Some(Cow::Borrowed(cell))
    }

    fn whole_row(&self) -> Value {
        let mut map = HashMap::with_capacity(self.schema.columns.len());
        for (col, val) in self.schema.columns.iter().zip(self.row.iter()) {
            let rendered = if col.name == nodedb_types::columnar::schema::TS_SYSTEM
                && let Value::Integer(ordinal) = val
            {
                Value::Integer(nodedb_types::ordinal_to_ms(*ordinal))
            } else {
                val.clone()
            };
            map.insert(col.name.clone(), rendered);
        }
        Value::Object(map)
    }
}

/// Zero-allocation `RowLookup` view over a parsed ILP timeseries line.
struct IlpLineView<'a> {
    line: &'a IlpLine<'a>,
    time_key: Option<&'a str>,
    ts_ms: i64,
}

impl RowLookup for IlpLineView<'_> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        if self.time_key.is_some_and(|tk| tk == field) {
            return Some(Cow::Owned(Value::Integer(self.ts_ms)));
        }
        if let Some((_, val)) = self.line.fields.iter().rfind(|(k, _)| k.as_ref() == field) {
            return Some(Cow::Owned(ilp_field_value(val)));
        }
        if let Some((_, val)) = self.line.tags.iter().rfind(|(k, _)| k.as_ref() == field) {
            return Some(Cow::Owned(Value::String(val.as_ref().to_string())));
        }
        None
    }

    fn whole_row(&self) -> Value {
        let mut map = HashMap::with_capacity(self.line.tags.len() + self.line.fields.len() + 1);
        for (k, v) in &self.line.tags {
            map.insert(k.to_string(), Value::String(v.as_ref().to_string()));
        }
        for (k, v) in &self.line.fields {
            map.insert(k.to_string(), ilp_field_value(v));
        }
        if let Some(tk) = self.time_key {
            map.insert(tk.to_string(), Value::Integer(self.ts_ms));
        }
        Value::Object(map)
    }
}

/// Case-insensitive `RowLookup` view over a vector-primary sidecar map
/// (whose keys are normalized to ASCII lowercase) with optional identity
/// fallback when omitted from the sidecar map.
struct VectorMapView<'a> {
    fields: &'a HashMap<String, Value>,
    identity_column: &'a str,
    identity: Option<&'a RowIdentity>,
}

impl RowLookup for VectorMapView<'_> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        if let Some(val) = self
            .fields
            .get(field)
            .or_else(|| self.fields.get(&field.to_ascii_lowercase()))
        {
            return Some(Cow::Borrowed(val));
        }
        if let Some(id) = self.identity
            && (field == self.identity_column || field.eq_ignore_ascii_case(self.identity_column))
        {
            return Some(Cow::Owned(Value::String(id.as_str().to_string())));
        }
        None
    }

    fn whole_row(&self) -> Value {
        let mut map = self.fields.clone();
        if let Some(id) = self.identity
            && !map.contains_key(self.identity_column)
        {
            map.insert(
                self.identity_column.to_string(),
                Value::String(id.as_str().to_string()),
            );
        }
        Value::Object(map)
    }
}

fn ilp_field_value(value: &FieldValue<'_>) -> Value {
    match value {
        FieldValue::Float(f) => Value::Float(*f),
        FieldValue::Int(i) => Value::Integer(*i),
        FieldValue::UInt(u) => i64::try_from(*u)
            .map(Value::Integer)
            .unwrap_or_else(|_| Value::Float(*u as f64)),
        FieldValue::Str(s) => Value::String(s.as_ref().to_string()),
        FieldValue::Bool(b) => Value::Bool(*b),
    }
}

impl CoreLoop {
    /// The subquery values the current write's `CHECK`s are judged against.
    ///
    /// A committed record's validate and install, a Calvin stage and a WAL
    /// replay all apply a row that its statement's stage judged.
    pub(in crate::data::executor) fn check_subqueries(&self) -> CheckSubqueries {
        if self.replaying_wal || self.apply_scope.applies_judged_checks() {
            return CheckSubqueries::Judged;
        }
        self.apply_scope.check_subqueries.clone()
    }

    /// Evaluate table `CHECK` constraints against any [`RowLookup`] row
    /// (already materialized `Value::Object`, `HashMap<String, Value>`, etc.).
    pub(in crate::data::executor) fn check_row_constraints<R: RowLookup + ?Sized>(
        &self,
        config_key: &(DatabaseId, TenantId, String),
        row: &R,
    ) -> Result<(), ErrorCode> {
        let Some(config) = self.judged_doc_config(config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        check_constraints_on_row(
            &config.check_constraints,
            row,
            &self.crs_context(),
            &self.check_subqueries(),
        )
    }

    /// Evaluate table `CHECK` constraints against a vector-primary sidecar map
    /// (whose field names are ASCII-lowercased on ingest) with optional
    /// identity fallback.
    pub(in crate::data::executor) fn check_vector_constraints(
        &self,
        config_key: &(DatabaseId, TenantId, String),
        fields: &HashMap<String, Value>,
        identity: Option<&RowIdentity>,
    ) -> Result<(), ErrorCode> {
        let Some(config) = self.judged_doc_config(config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        let id_col = config
            .declared_key
            .as_deref()
            .unwrap_or(DEFAULT_IDENTITY_COLUMN);
        let view = VectorMapView {
            fields,
            identity_column: id_col,
            identity,
        };
        check_constraints_on_row(
            &config.check_constraints,
            &view,
            &self.crs_context(),
            &self.check_subqueries(),
        )
    }

    /// Evaluate table `CHECK` constraints against a MessagePack (or JSON)
    /// canonical document body, attaching `identity` under the collection's
    /// identity column when supplied and absent from the body.
    pub(in crate::data::executor) fn check_canonical_document_constraints(
        &self,
        config_key: &(DatabaseId, TenantId, String),
        body: &[u8],
        identity: Option<&RowIdentity>,
    ) -> Result<(), ErrorCode> {
        let Some(config) = self.judged_doc_config(config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        let mut doc = doc_format::decode_document_value(body).map_err(ErrorCode::from)?;
        if let Some(id) = identity {
            let id_col = config
                .declared_key
                .as_deref()
                .unwrap_or(DEFAULT_IDENTITY_COLUMN);
            attach_row_id(&mut doc, id, id_col);
        }
        check_constraints_on_row(
            &config.check_constraints,
            &doc,
            &self.crs_context(),
            &self.check_subqueries(),
        )
    }

    /// Evaluate table `CHECK` constraints against a stored row body
    /// (Binary Tuple when `strict_schema` is `Some`, MessagePack/JSON otherwise).
    pub(in crate::data::executor) fn check_stored_document_constraints(
        &self,
        config_key: &(DatabaseId, TenantId, String),
        stored: &[u8],
        strict_schema: Option<&StrictSchema>,
        identity: Option<&RowIdentity>,
        identity_column: &str,
    ) -> Result<(), ErrorCode> {
        let Some(config) = self.judged_doc_config(config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        let mut doc = doc_format::decode_typed_document_or_binary_tuple(
            stored,
            strict_schema,
            "CHECK constraint row",
        )
        .map_err(ErrorCode::from)?;
        if let Some(id) = identity {
            attach_row_id(&mut doc, id, identity_column);
        }
        check_constraints_on_row(
            &config.check_constraints,
            &doc,
            &self.crs_context(),
            &self.check_subqueries(),
        )
    }

    /// Evaluate table `CHECK` constraints against one KV row body.
    pub(in crate::data::executor) fn check_kv_constraints(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        body: &[u8],
        key: &[u8],
    ) -> Result<(), ErrorCode> {
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let Some(config) = self.judged_doc_config(&config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        check_kv_constraints_with(
            &config.check_constraints,
            KvRowNames {
                identity_column: config
                    .declared_key
                    .as_deref()
                    .unwrap_or(DEFAULT_IDENTITY_COLUMN),
                raw: &KvRawColumn::of(Some(config)),
            },
            body,
            key,
            CheckScope {
                crs: &self.crs_context(),
                subqueries: &self.check_subqueries(),
            },
        )
    }

    /// Evaluate table `CHECK` constraints against one schema-ordered
    /// columnar/spatial row slice.
    pub(in crate::data::executor) fn check_columnar_constraints(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        schema: &ColumnarSchema,
        row: &[Value],
    ) -> Result<(), ErrorCode> {
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let Some(config) = self.judged_doc_config(&config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        let view = ColumnarRowView { schema, row };
        check_constraints_on_row(
            &config.check_constraints,
            &view,
            &self.crs_context(),
            &self.check_subqueries(),
        )
    }

    /// Evaluate table `CHECK` constraints against every parsed ILP timeseries line.
    pub(in crate::data::executor) fn check_timeseries_ilp_constraints(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        lines: &[IlpLine<'_>],
        time_key: Option<&str>,
        default_timestamp_ms: i64,
    ) -> Result<(), ErrorCode> {
        let config_key = (
            DatabaseId::new(database_id),
            TenantId::new(tid),
            collection.to_string(),
        );
        let Some(config) = self.judged_doc_config(&config_key) else {
            return Ok(());
        };
        if config.check_constraints.is_empty() {
            return Ok(());
        }
        let crs = self.crs_context();
        let subqueries = self.check_subqueries();
        for line in lines {
            let ts_ms = line
                .timestamp_ns
                .map(|ns| ns / NANOS_PER_MILLI)
                .unwrap_or(default_timestamp_ms);
            let view = IlpLineView {
                line,
                time_key,
                ts_ms,
            };
            check_constraints_on_row(&config.check_constraints, &view, &crs, &subqueries)?;
        }
        Ok(())
    }
}

/// Evaluate pre-fetched `checks` against one KV row body + key.
///
/// Standalone so KV atomic handlers (`incr`, `cas`, etc.) can capture
/// `checks` before mutably borrowing `kv_engine`.
pub(in crate::data::executor) fn check_kv_constraints_with(
    checks: &[CompiledCheckConstraint],
    names: KvRowNames<'_>,
    body: &[u8],
    key: &[u8],
    scope: CheckScope<'_>,
) -> Result<(), ErrorCode> {
    if checks.is_empty() {
        return Ok(());
    }
    // A value outside its column's type has no verdict under a `CHECK`.
    if let Some(column) = names.raw.unfit_column(body) {
        return Err(ErrorCode::DataException {
            detail: format!(
                "the value does not fit column '{column}', which a CHECK constraint judges"
            ),
        });
    }
    let mut row = names
        .raw
        .row_of(body)
        .map_err(|e| ErrorCode::DataException {
            detail: e.to_string(),
        })?;
    let key_display = String::from_utf8_lossy(key);
    let identity = RowIdentity::from_user_key(key_display.as_ref());
    attach_row_id(&mut row, &identity, names.identity_column);
    check_constraints_on_row(checks, &row, scope.crs, scope.subqueries)
}

#[cfg(test)]
#[path = "check_tests.rs"]
mod tests;
