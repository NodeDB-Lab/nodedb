// SPDX-License-Identifier: BUSL-1.1

//! Schema inference, field coercion, bitemporal column injection, and
//! schema-ordered row <-> object conversion.

use nodedb_types::DEFAULT_IDENTITY_COLUMN;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::types::{DatabaseId, TenantId};

impl CoreLoop {
    /// Ensure a `MutationEngine` is registered for `engine_key`, creating an
    /// empty one (schema resolved from `schema_bytes`, falling back to
    /// inference from `first_row`) when absent, then return its schema.
    ///
    /// Shared by the durable insert path (`execute_columnar_insert`) and the
    /// in-transaction staging path (`stage_columnar_insert`) so a staged
    /// `INSERT` into a collection with no prior durable write registers the
    /// SAME schema a same-transaction `SELECT` will find — without that, an
    /// in-transaction `INSERT` immediately followed by a `SELECT` on a
    /// brand-new collection would hit `execute_columnar_scan`'s "missing
    /// engine -> empty result" branch and never see the staged row, breaking
    /// read-your-own-writes for the first insert into a collection.
    ///
    /// Creating the engine here (rather than only at COMMIT) is safe on
    /// ROLLBACK: an empty, zero-row `MutationEngine` is indistinguishable
    /// from "not yet created" for every read path, and the durable insert
    /// path already treats engine creation as idempotent
    /// (`if !self.columnar_engines.contains_key(...)`).
    ///
    /// Fails when `schema_bytes` is present but does not decode. A sampled
    /// row never stands in for a declared schema.
    pub(in crate::data::executor) fn ensure_columnar_engine_schema(
        &mut self,
        engine_key: &(DatabaseId, TenantId, String),
        collection: &str,
        bitemporal: bool,
        first_row: &Value,
        schema_bytes: &[u8],
    ) -> crate::Result<ColumnarSchema> {
        if let Some(engine) = self.columnar_engines.get(engine_key) {
            return Ok(engine.schema().clone());
        }
        let base_schema = if schema_bytes.is_empty() {
            infer_schema_from_value(first_row)
        } else {
            zerompk::from_msgpack::<ColumnarSchema>(schema_bytes).map_err(|e| {
                crate::Error::BadRequest {
                    detail: format!("columnar schema of '{collection}' does not decode: {e}"),
                }
            })?
        };
        // The registered config carries each column `ALTER ... ADD COLUMN`
        // added, with the version and backfill a plan's schema lacks. A
        // column an open transaction added is left out: the engine outlives
        // the transaction, and a ROLLBACK cannot take the column out of it.
        let base_schema = match self.doc_configs.get(engine_key) {
            Some(config) => {
                let mut committed = base_schema;
                committed
                    .columns
                    .retain(|c| !config.pending.as_ref().is_some_and(|p| p.holds(&c.name)));
                super::schema_adopt::widened_schema(&committed, &config.added_columns, collection)?
            }
            None => base_schema,
        };
        let schema = if bitemporal {
            prepend_bitemporal_columns(base_schema)
        } else {
            base_schema
        };
        let engine = nodedb_columnar::MutationEngine::with_flush_threshold(
            collection.to_string(),
            schema.clone(),
            self.query_tuning.columnar_flush_threshold,
        );
        self.columnar_engines.insert(engine_key.clone(), engine);
        Ok(schema)
    }
}

/// Build a `nodedb_types::Value::Object` from a schema-ordered row, every
/// cell as stored. Used by the ON CONFLICT DO UPDATE path to present
/// `existing` and `EXCLUDED` rows to `apply_on_conflict_updates`, and by a
/// row image that is stored again. A row a user or a policy sees goes
/// through [`row_values_to_user_object`].
pub(in crate::data::executor) fn row_values_to_object(
    schema: &ColumnarSchema,
    row: &[Value],
) -> nodedb_types::Value {
    let mut map = std::collections::HashMap::with_capacity(schema.columns.len());
    for (col, val) in schema.columns.iter().zip(row.iter()) {
        map.insert(col.name.clone(), val.clone());
    }
    nodedb_types::Value::Object(map)
}

/// [`row_values_to_object`] with `_ts_system` rendered in milliseconds
/// (`render_system_ms`). The object a WHERE predicate, a write policy, a
/// `RETURNING` projection or a scan reads.
pub(in crate::data::executor) fn row_values_to_user_object(
    schema: &ColumnarSchema,
    row: &[Value],
) -> nodedb_types::Value {
    let mut map = std::collections::HashMap::with_capacity(schema.columns.len());
    for (col, val) in schema.columns.iter().zip(row.iter()) {
        map.insert(col.name.clone(), user_cell(col, val));
    }
    nodedb_types::Value::Object(map)
}

/// The value a user reads for the stored `cell` of `column`.
pub(in crate::data::executor) fn user_cell(column: &ColumnDef, cell: &Value) -> Value {
    match (&column.column_type, cell) {
        (ColumnType::Vector(_), Value::Bytes(bytes)) => vector_values(bytes),
        _ => render_system_ms(&column.name, cell),
    }
}

/// A staged vector cell holds its little-endian `f32` bytes. A user reads it
/// as the array a committed row reads.
fn vector_values(bytes: &[u8]) -> Value {
    let (cells, _) = bytes.as_chunks::<4>();
    Value::Array(
        cells
            .iter()
            .map(|cell| Value::Float(f64::from(f32::from_le_bytes(*cell))))
            .collect(),
    )
}

/// The cell a user reads for column `column`. A bitemporal columnar row
/// stores a system-time ordinal in `_ts_system`, and a user reads its
/// millisecond (`ordinal_to_ms`). Every other cell reads as stored.
pub(in crate::data::executor) fn render_system_ms(column: &str, cell: &Value) -> Value {
    match cell {
        Value::Integer(ordinal) if column == TS_SYSTEM => {
            Value::Integer(nodedb_types::ordinal_to_ms(*ordinal))
        }
        other => other.clone(),
    }
}

/// Coerce a `nodedb_types::Value` field to the value `column` stores.
///
/// Every column converts by the strict document coercion rule, declared
/// numeric width included, so columnar and strict collections accept and
/// refuse the same values. A refusal names the column. Text the type cannot
/// read is `InvalidTextRepresentation`, a value of the wrong kind is
/// `DatatypeMismatch`, and a value past the type's range or the declared
/// width is `NumericValueOutOfRange`. The memtable stores every shape the
/// coercion yields.
///
/// A `SYSTEM_TIMESTAMP` column is the one exception. The columnar write path
/// assigns no value to it, so it stores the instant the row carries, in the
/// two forms the planner's type guard admits: `DateTime` and `Integer`.
///
/// A row that names no value for `column` was written before the column
/// existed: a planned write fills every omitted column with its DEFAULT or
/// NULL first. Such a row takes the column's backfill, the value it reads in
/// a segment that predates the column. An explicit NULL stays NULL.
pub(in crate::data::executor) fn ndb_field_to_value(
    val: Option<&Value>,
    column: &ColumnDef,
) -> crate::Result<Value> {
    match (&column.column_type, val) {
        (_, None) => match column.backfill_value() {
            Ok(Value::Null) => Ok(Value::Null),
            Ok(backfill) => crate::data::executor::strict_format::coerce_value(&backfill, column),
            Err(e) => Err(crate::Error::Serialization {
                format: "msgpack".to_string(),
                detail: format!("backfill of column '{}' does not decode: {e}", column.name),
            }),
        },
        (_, Some(Value::Null)) => Ok(Value::Null),
        (ColumnType::SystemTimestamp, Some(v @ (Value::DateTime(_) | Value::Integer(_)))) => {
            Ok(v.clone())
        }
        (_, Some(val)) => crate::data::executor::strict_format::coerce_value(val, column),
    }
}

/// Coerce every cell of the schema-ordered `row` to the value its column
/// stores, in place. An UPDATE runs this on each post-image before the
/// engine stores it, the rule an INSERT applies to each new row.
pub(in crate::data::executor) fn coerce_columnar_row(
    schema: &ColumnarSchema,
    row: &mut [Value],
) -> crate::Result<()> {
    for (column, cell) in schema.columns.iter().zip(row.iter_mut()) {
        let coerced = ndb_field_to_value(Some(&*cell), column)?;
        *cell = coerced;
    }
    Ok(())
}

/// Infer a columnar schema from a `nodedb_types::Value::Object` (first row).
///
/// Last resort only: reached when the collection has no catalog schema to send
/// (`schema_bytes` empty) — a test fixture, or a WAL redo record replayed
/// before the boot-time schema seed. Types come from the row's own values;
/// a column's *name* says nothing about its type, so a column called
/// `timestamp` holding a string is a string column.
///
/// The schema always carries a primary key: the row's `id` column, else a
/// required `id` String column. A collection with no catalog schema still
/// carries the planner's `id` identity column in every row, so a row with no
/// `id` is refused at insert rather than stored in an engine with no key.
pub(in crate::data::executor) fn infer_schema_from_value(row: &Value) -> ColumnarSchema {
    let obj = match row {
        Value::Object(m) => m,
        _ => {
            return ColumnarSchema {
                columns: vec![
                    ColumnDef::required(DEFAULT_IDENTITY_COLUMN, ColumnType::String)
                        .with_primary_key(),
                    ColumnDef::nullable("value", ColumnType::Float64),
                ],
                version: 1,
            };
        }
    };

    let mut columns = Vec::new();
    for (key, val) in obj {
        let col_type = match val {
            Value::Float(_) => ColumnType::Float64,
            Value::Integer(_) => ColumnType::Int64,
            Value::Bool(_) => ColumnType::Bool,
            Value::DateTime(_) => ColumnType::Timestamptz,
            Value::NaiveDateTime(_) => ColumnType::Timestamp,
            Value::Geometry(_) => ColumnType::Geometry,
            Value::Bytes(_) => ColumnType::Bytes,
            Value::Object(_) | Value::Array(_) => ColumnType::Json,
            _ => ColumnType::String,
        };
        let lower = key.to_lowercase();
        if lower == "id" {
            columns.push(ColumnDef::required(key.clone(), col_type).with_primary_key());
        } else {
            columns.push(ColumnDef::nullable(key.clone(), col_type));
        }
    }

    if !columns.iter().any(|column| column.primary_key) {
        columns.insert(
            0,
            ColumnDef::required(DEFAULT_IDENTITY_COLUMN, ColumnType::String).with_primary_key(),
        );
    }

    // Valid by construction: the names are the keys of one map, no key is
    // `id` when the synthesized key joins, the key column is required, and no
    // inferred type is a vector.
    ColumnarSchema {
        columns,
        version: 1,
    }
}

/// Prepend the three reserved bitemporal columns (`_ts_system`,
/// `_ts_valid_from`, `_ts_valid_until`) at positions 0/1/2 of a columnar
/// schema. All three are required Int64; `_ts_system` is engine-stamped
/// on every write, the valid-time pair is client-provided (or defaults
/// to the open interval).
///
/// A base schema that already lists a reserved column loses it, so the
/// triple appears once, at 0/1/2. A schema inferred from a row that carries
/// its temporal columns (a restored version, or a row with client valid
/// time) lists them. The result is valid by construction: `base` is a valid
/// schema, the reserved names leave it, and the triple adds three distinct,
/// non-key, non-null columns.
pub(in crate::data::executor) fn prepend_bitemporal_columns(
    base: ColumnarSchema,
) -> ColumnarSchema {
    let reserved = [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL];
    let mut columns = Vec::with_capacity(3 + base.columns.len());
    columns.push(ColumnDef::required(TS_SYSTEM, ColumnType::Int64));
    columns.push(ColumnDef::required(TS_VALID_FROM, ColumnType::Int64));
    columns.push(ColumnDef::required(TS_VALID_UNTIL, ColumnType::Int64));
    columns.extend(
        base.columns
            .into_iter()
            .filter(|column| !reserved.contains(&column.name.as_str())),
    );
    ColumnarSchema {
        columns,
        version: base.version,
    }
}

#[cfg(test)]
#[path = "schema_tests.rs"]
mod tests;

#[cfg(test)]
mod user_cell_tests {
    use super::*;

    #[test]
    fn a_staged_vector_cell_reads_as_an_array() {
        let column = ColumnDef::nullable("emb", ColumnType::Vector(2));
        let bytes = [1.0f32, 0.0].iter().flat_map(|f| f.to_le_bytes()).collect();
        assert_eq!(
            user_cell(&column, &Value::Bytes(bytes)),
            Value::Array(vec![Value::Float(1.0), Value::Float(0.0)])
        );
    }
}
