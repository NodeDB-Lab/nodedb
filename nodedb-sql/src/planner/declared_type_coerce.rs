// SPDX-License-Identifier: Apache-2.0

//! Coerce literal DML values into the representation their declared column
//! type requires, for engines that persist the planner's values verbatim.
//!
//! # Why this exists
//!
//! A fractional SQL literal resolves to [`SqlValue::Decimal`] (see
//! `resolver::expr::value::convert_value`, which prefers exact decimal
//! arithmetic over a lossy `f64`). Decimal has no msgpack scalar form, so the
//! Origin planner serializes it as a msgpack *string*. Engines with a typed
//! write path re-type each field against the declared column type before
//! storing it — the strict document encoder parses that string back into a
//! float — so the stored cell always matches what the column declared.
//!
//! Two engines have no typed schema — key-value and document-schemaless. The
//! Data Plane re-types only their declared integer, float, and decimal
//! columns, and stores every other value as handed. Left uncoerced, a column declared
//! `REAL` / `DOUBLE` holds the string `"1.5"` while `RowDescription` advertises
//! float4 / float8, and the pgwire encoder — which correctly refuses to encode
//! a non-number under a numeric OID — transmits SQL NULL. The client asked for
//! four bytes of `real` and gets nothing: a stored value silently lost in
//! flight.
//!
//! Coercing here, where the declared column types are already in hand, is what
//! makes the declared type authoritative on those write paths too. It is
//! applied on every engine's `VALUES` and `SET` path rather than only theirs:
//! an engine that re-types on write is unaffected by a value arriving
//! pre-typed, and branching on engine here would put a routing decision outside
//! `EngineRules` for no behavioural gain.
//!
//! # Scope
//!
//! [`SqlDataType::Int64`] and [`SqlDataType::Float64`] columns are coerced
//! symmetrically — this is not a float special case. They are two declared
//! types whose stored representation is decided by the declaration rather
//! than by the value: nodedb keeps every integer as an `i64` and every float
//! as an `f64`, and the declared width that drives the wire OID (see
//! `ColumnInfo::int_width` / `ColumnInfo::float_width`) is only honest if the
//! stored cell is a number of that family to begin with.
//!
//! [`SqlDataType::Timestamp`] and [`SqlDataType::Timestamptz`] columns are
//! coerced to a typed instant, once, here, for every engine. An integer time
//! literal carries no unit of its own, and the engines that re-type on write
//! disagree on one (the strict encoder reads an integer as microseconds, the
//! columnar family as milliseconds), while the engines that store the
//! planner's value verbatim would persist the bare integer and leave the read
//! side to guess. Resolving the literal here fixes the unit in one place:
//! SQL reads an integer time literal as epoch milliseconds, the unit every
//! engine already reads it as through its own ingest paths. A text literal is
//! parsed here for the same reason, so an unparseable spelling is refused at
//! the statement instead of being stored as text that no read can render.
//!
//! A [`SqlDataType::Decimal`] column with a declared `DECIMAL(p,s)` typmod
//! is fitted to it here, for every engine. The value rounds to `s` digits and
//! one with more than `p - s` integer digits is refused. A plain `DECIMAL`
//! keeps every digit it is given.
//!
//! A column declared `VECTOR(dim)` turns an array literal into an array of
//! floats, for every engine. See `declared_vector_coerce` for the element rule.
//!
//! Every other declared type has one unambiguous literal form already and
//! passes through untouched.
//!
//! The numeric conversions mirror the strict document encoder's
//! `coerce_value`, so the two engines accept and reject exactly the same
//! literals for a given declared type.
//!
//! # Relation to the Data Plane rule
//!
//! The key-value and document-schemaless write paths re-type every value
//! stored under a declared integer, float, or decimal column on the
//! Data Plane, through the strict encoder's `coerce_value` and the declared
//! width. That rule covers computed values, which this pass never sees.
//!
//! This pass still runs for literals and for constants folded at plan time.
//! It refuses a bad value at plan time with the column named. The DDL
//! `DEFAULT` gate and the predicate coercion share it. Fitting is idempotent,
//! so a value fitted here is unchanged by the Data Plane pass.

use nodedb_crs::CrsContext;
use nodedb_types::columnar::{ColumnType, DecimalTypmod};
use nodedb_types::datetime::NdbDateTime;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use super::assignment_fold::fold_write_constant;
use super::declared_vector_coerce::{coerce_to_vector, declared_vector_dim};
use super::dml_helpers::{check_declared_float_ranges, check_declared_int_ranges};
use crate::error::{Result, SqlError};
use crate::types::{ColumnInfo, SqlDataType, SqlExpr, SqlValue};

/// Coerce one literal bound for `column` by the write-side rule, then
/// range-check it against the column's declared width.
///
/// The one entry a caller outside the planner uses for a literal that will
/// reach storage under `column`: a DDL gate checks a column `DEFAULT` through
/// it, so a default is accepted or refused exactly as the same literal in a
/// `VALUES` clause is. The primary-key column keeps its literal as written,
/// the same exemption every `VALUES` and `SET` path carries, unless its
/// declared type is a typed instant — see [`coerce_rows_to_declared_types`].
///
/// Errors name the column and the literal.
pub fn coerce_write_literal(column: &ColumnInfo, value: SqlValue) -> Result<SqlValue> {
    if column.is_primary_key && !is_coerced_key_type(&column.data_type) {
        return Ok(value);
    }
    let coerced = coerce_for_column(&column.name, column, value, false)?;
    let row = [vec![(column.name.clone(), coerced)]];
    check_declared_int_ranges(std::slice::from_ref(column), &row)?;
    check_declared_float_ranges(std::slice::from_ref(column), &row)?;
    let [mut row] = row;
    Ok(row.swap_remove(0).1)
}

/// Coerce every value in one `(column, value)` row to its declared column
/// type, in place, relaxing vector-element `NULL` checks when `describing` is
/// true.
///
/// Columns absent from `declared_columns` (a KV collection's untyped
/// `key`/`value` convention, a `ttl` pseudo-column) are left untouched, as is
/// `exempt_column` unless its declared type is a typed instant — see
/// [`coerce_rows_to_declared_types`] for why the primary key is exempt, and
/// why an instant-typed one is not.
pub(super) fn coerce_row_to_declared_types(
    declared_columns: &[ColumnInfo],
    row: &mut [(String, SqlValue)],
    exempt_column: Option<&str>,
    describing: bool,
) -> Result<()> {
    for (name, value) in row.iter_mut() {
        let Some(column) = declared_columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name.as_str()))
        else {
            continue;
        };
        if is_exempt(exempt_column, column) {
            continue;
        }
        let taken = std::mem::replace(value, SqlValue::Null);
        *value = coerce_for_column(name.as_str(), column, taken, describing)?;
    }
    Ok(())
}

/// [`coerce_row_to_declared_types`] across every row of a `VALUES` clause.
///
/// # Why the primary key is exempt
///
/// A row's key is not stored as a typed cell: the KV engine keys on
/// `sql_value_to_bytes` of the literal and the document engines on
/// `sql_value_to_string` of it, and the *read* side renders its own
/// `WHERE pk = <literal>` through those same functions with no coercion in
/// between. Re-typing only the write side would let an inserted key and the
/// key that looks it up disagree byte-for-byte — `VALUES (5.0)` stored under
/// `"5"` but searched for as `"5.0"` — turning a wire-fidelity fix into
/// unfindable rows. The key column keeps its literal exactly as written on
/// both sides.
///
/// # Why an instant-typed primary key is the one exception
///
/// That argument is about matching literal renderings on both sides, not
/// about leaving the value untyped. A `TIMESTAMP`/`TIMESTAMPTZ` key is
/// excluded from the exemption by [`is_exempt`] reading [`is_instant`] — the
/// read side (`compare_type`) does the same, so both sides agree on the
/// typed instant rather than the bare literal. Leaving it untyped here would
/// make an integer literal order against nothing and cause two spellings of
/// one instant (`1583402400000` vs `'2020-03-05 10:00:00'`) to disagree.
pub(super) fn coerce_rows_to_declared_types(
    declared_columns: &[ColumnInfo],
    rows: &mut [Vec<(String, SqlValue)>],
    exempt_column: Option<&str>,
    describing: bool,
) -> Result<()> {
    for row in rows.iter_mut() {
        coerce_row_to_declared_types(declared_columns, row, exempt_column, describing)?;
    }
    Ok(())
}

/// [`coerce_row_to_declared_types`] for `SET col = <expr>` assignments.
///
/// A constant assignment carries a value at plan time. A literal, a constant
/// `ARRAY[...]`, a negated literal, and constant arithmetic all fold through
/// [`fold_write_constant`]. The folded value is coerced as an `INSERT` row
/// cell is, and replaces the expression as a literal.
///
/// A computed assignment (`SET n = n + 1`) stays an expression. The engine
/// evaluates it and re-types the result by the same numeric rule before it
/// stores the row.
///
/// `exempt_column` carries the primary-key exemption, for the same reason as
/// on `VALUES`. `SET pk = <literal>` rewrites the row's identity, which the
/// engines derive from the literal's own rendering. Its expression is left
/// exactly as written unless its declared type is a typed instant.
pub(super) fn coerce_assignments_to_declared_types(
    declared_columns: &[ColumnInfo],
    assignments: &mut [(String, SqlExpr)],
    exempt_column: Option<&str>,
    crs: &CrsContext<'_>,
    describing: bool,
) -> Result<()> {
    for (name, expr) in assignments.iter_mut() {
        let Some(column) = declared_columns
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name.as_str()))
        else {
            continue;
        };
        if is_exempt(exempt_column, column) {
            continue;
        }
        let Some(value) = fold_write_constant(expr, crs)? else {
            continue;
        };
        *expr = SqlExpr::Literal(coerce_for_column(name.as_str(), column, value, describing)?);
    }
    Ok(())
}

/// Whether `column` is the exempted primary-key column, compared the same
/// case-insensitive way as every other column-name lookup here, unless its
/// declared type coerces on keys ([`is_coerced_key_type`]).
fn is_exempt(exempt_column: Option<&str>, column: &ColumnInfo) -> bool {
    exempt_column.is_some_and(|exempt| exempt.eq_ignore_ascii_case(&column.name))
        && !is_coerced_key_type(&column.data_type)
}

/// Whether a declared type stores a typed instant.
pub(crate) fn is_instant(declared: &SqlDataType) -> bool {
    matches!(declared, SqlDataType::Timestamp | SqlDataType::Timestamptz)
}

/// Whether a primary-key column of `declared` type still runs write-side
/// coercion and read-side literal typing.
///
/// Instant, decimal, UUID, bytea, and duration keys coerce to their typed
/// values so alternate spellings (epoch vs ISO, `1` vs `1.00`, uppercase vs
/// lowercase UUID or `\x` hex, `'1 hour'` vs `INTERVAL '60 minutes'`) map to
/// one canonical key on write and lookup alike.
pub(crate) fn is_coerced_key_type(declared: &SqlDataType) -> bool {
    is_instant(declared)
        || matches!(
            declared,
            SqlDataType::Decimal(_)
                | SqlDataType::Uuid
                | SqlDataType::Bytes
                | SqlDataType::Duration
        )
}

/// Coerce one literal written to `column`, reported under the name `name`.
///
/// A column declared `VECTOR(dim)` takes the vector rule even when its
/// advertised [`SqlDataType`] is text, as on a schemaless or columnar-family
/// collection. Every other column takes [`coerce_value_inner`] for its type.
fn coerce_for_column(
    name: &str,
    column: &ColumnInfo,
    value: SqlValue,
    describing: bool,
) -> Result<SqlValue> {
    if let Some(dim) = declared_vector_dim(column) {
        return coerce_to_vector(name, value, dim, describing);
    }
    // A schemaless or columnar-family column keeps JSON as the text given.
    if column.data_type == SqlDataType::String
        && declared_column_type(column) == Some(ColumnType::Json)
        && let SqlValue::String(text) = &value
        && crate::params_composite::sql_value_from_json_text(text).is_err()
    {
        return Err(invalid_text("json", text.clone()));
    }
    if column.data_type == SqlDataType::String && !holds_text(column) {
        return Ok(match value {
            SqlValue::Bool(_) | SqlValue::Int(_) | SqlValue::Float(_) | SqlValue::Decimal(_) => {
                value
            }
            other => coerce_to_text(other),
        });
    }
    coerce_value_inner(name, value, &column.data_type, describing)
}

/// The type the DDL text of `column` declares. A schemaless or
/// columnar-family column advertises text for a type it stores as text, such
/// as `JSON`, and for a type name it does not know.
fn declared_column_type(column: &ColumnInfo) -> Option<ColumnType> {
    ColumnType::from_declared_type(column.raw_type.as_deref()?)
}

/// Whether a column that advertises text is declared as text. A column with
/// no declared text comes from a typed schema.
fn holds_text(column: &ColumnInfo) -> bool {
    column.raw_type.is_none() || declared_column_type(column) == Some(ColumnType::String)
}

/// Coerce one literal to `declared`, returning it unchanged when the declared
/// type imposes no representation of its own.
///
/// The one rule for a literal bound for a declared column on the write side
/// (`VALUES`, `SET`). The read side reads a numeric literal compared with an
/// instant column through it too (`compare_type`), so a row is found by the
/// same epoch literal that stored it.
pub(crate) fn coerce_value(
    column: &str,
    value: SqlValue,
    declared: &SqlDataType,
) -> Result<SqlValue> {
    coerce_value_inner(column, value, declared, false)
}

fn coerce_value_inner(
    column: &str,
    value: SqlValue,
    declared: &SqlDataType,
    describing: bool,
) -> Result<SqlValue> {
    match declared {
        SqlDataType::Int64 => coerce_to_int(column, value),
        SqlDataType::Float64 => coerce_to_float(column, value),
        SqlDataType::Timestamp | SqlDataType::Timestamptz => {
            coerce_to_instant(column, value, declared)
        }
        SqlDataType::Decimal(typmod) => coerce_to_decimal(column, value, *typmod),
        SqlDataType::Vector(dim) => coerce_to_vector(column, value, *dim, describing),
        SqlDataType::Bytes => coerce_to_bytes(column, value),
        SqlDataType::Json => coerce_to_json(value),
        SqlDataType::String => Ok(coerce_to_text(value)),
        SqlDataType::Bool | SqlDataType::Uuid | SqlDataType::Duration => {
            coerce_to_scalar(column, declared, value)
        }
        SqlDataType::Geometry | SqlDataType::Unknown => Ok(value),
    }
}

/// `BOOL`, `UUID` or `INTERVAL` column: the value of that type `value` is.
///
/// Text becomes the value it spells, and text that spells none is refused. An
/// integer is a truth value to a `BOOL` and microseconds to an `INTERVAL`, as
/// the strict encoder reads it. Any other kind is refused. The rule runs here
/// for every engine: a schemaless row keeps what the planner hands it, and a
/// client cannot read `maybe` or `1.5` as a boolean.
fn coerce_to_scalar(column: &str, declared: &SqlDataType, value: SqlValue) -> Result<SqlValue> {
    let typed = match (declared, &value) {
        (_, SqlValue::Null)
        | (SqlDataType::Bool, SqlValue::Bool(_))
        | (SqlDataType::Uuid, SqlValue::Uuid(_))
        | (SqlDataType::Duration, SqlValue::Duration(_)) => return Ok(value),
        (SqlDataType::Bool, SqlValue::Int(n)) => return Ok(SqlValue::Bool(*n != 0)),
        (SqlDataType::Duration, SqlValue::Int(micros)) => {
            return Ok(SqlValue::Duration(nodedb_types::NdbDuration::from_micros(
                *micros,
            )));
        }
        (SqlDataType::Bool, SqlValue::String(text)) => nodedb_query::cast::parse_bool(text)
            .ok()
            .map(SqlValue::Bool),
        (SqlDataType::Uuid, SqlValue::String(text)) => {
            nodedb_types::id_gen::canonical_uuid(text.trim()).map(SqlValue::Uuid)
        }
        (SqlDataType::Duration, SqlValue::String(text)) => {
            nodedb_types::NdbDuration::parse(text).map(SqlValue::Duration)
        }
        _ => None,
    };
    let type_name = match declared {
        SqlDataType::Bool => "boolean",
        SqlDataType::Uuid => "uuid",
        _ => "interval",
    };
    match (typed, value) {
        (Some(typed), _) => Ok(typed),
        (None, SqlValue::String(text)) => Err(invalid_text(type_name, text)),
        (None, other) => Err(SqlError::DatatypeMismatch {
            detail: format!(
                "column '{column}' is of type {type_name} but the value is {}",
                literal_kind(&other)
            ),
        }),
    }
}

/// Integer column: an `i64` passes through; a float or decimal literal is
/// accepted only when it names a whole number, and a numeric string is parsed.
///
/// A fractional literal is refused rather than truncated — the column declared
/// an integer, and silently dropping the fraction is the same class of
/// invisible data change this module exists to prevent. `NULL` and non-numeric
/// values are left alone: nullability and type checking are enforced
/// elsewhere, and this pass only fixes representation.
fn coerce_to_int(column: &str, value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::Float(f) => whole_f64(f)
            .map(SqlValue::Int)
            .ok_or_else(|| not_representable(column, &f.to_string(), "INT")),
        SqlValue::Decimal(d) => match d.is_integer().then(|| d.to_i64()).flatten() {
            Some(n) => Ok(SqlValue::Int(n)),
            None => Err(not_representable(column, &d.to_string(), "INT")),
        },
        SqlValue::String(s) => match s.trim().parse::<i64>() {
            Ok(n) => Ok(SqlValue::Int(n)),
            Err(_) => Err(invalid_text("integer", s)),
        },
        other => Ok(other),
    }
}

/// Float column: an `f64` passes through; integer and decimal literals become
/// the `f64` the column stores, and a numeric string is parsed.
///
/// Narrowing a decimal to `f64` is the same rounding PostgreSQL performs
/// assigning `numeric` to `double precision`, so it is not an error — only a
/// decimal with no `f64` image at all is refused.
fn coerce_to_float(column: &str, value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::Int(i) => Ok(SqlValue::Float(i as f64)),
        SqlValue::Decimal(d) => d
            .to_f64()
            .map(SqlValue::Float)
            .ok_or_else(|| not_representable(column, &d.to_string(), "FLOAT")),
        SqlValue::String(s) => match s.trim().parse::<f64>() {
            Ok(f) => Ok(SqlValue::Float(f)),
            Err(_) => Err(invalid_text("double precision", s)),
        },
        other => Ok(other),
    }
}

/// `DECIMAL` / `DECIMAL(p,s)` column: a numeric literal or numeric text
/// becomes an exact decimal, fitted by [`DecimalTypmod::fit`] when `(p,s)` is
/// declared.
///
/// `fit` is the rule the strict and columnar encoders apply, so every engine
/// rounds and refuses the same values. A value that does not fit is refused
/// as [`SqlError::DecimalOutOfRange`]. `NULL` and non-numeric kinds are left
/// alone, as for the other numeric columns.
fn coerce_to_decimal(
    column: &str,
    value: SqlValue,
    typmod: Option<DecimalTypmod>,
) -> Result<SqlValue> {
    let exact = match value {
        SqlValue::Decimal(d) => d,
        SqlValue::Int(i) => Decimal::from(i),
        SqlValue::Float(f) => Decimal::try_from(f)
            .map_err(|_| not_representable(column, &f.to_string(), "DECIMAL"))?,
        SqlValue::String(s) => {
            let trimmed = s.trim();
            if trimmed.contains('_') {
                return Err(invalid_text("numeric", s));
            }
            let parsed = if trimmed.contains(['e', 'E']) {
                Decimal::from_scientific(trimmed)
            } else {
                trimmed.parse::<Decimal>()
            };
            match parsed {
                Ok(d) => d,
                Err(_) => return Err(invalid_text("numeric", s)),
            }
        }
        other => return Ok(other),
    };
    match typmod {
        Some(typmod) => {
            typmod
                .fit(exact)
                .map(SqlValue::Decimal)
                .map_err(|source| SqlError::DecimalOutOfRange {
                    column: column.to_string(),
                    source,
                })
        }
        None => Ok(SqlValue::Decimal(exact)),
    }
}

/// Timestamp column: every accepted literal becomes the one typed instant
/// the column stores, tagged as the declared kind.
///
/// A typed literal keeps its instant and takes the declared tag, so a
/// `TIMESTAMP` column holds `SqlValue::Timestamp` and a `TIMESTAMPTZ` column
/// holds `SqlValue::Timestamptz` whichever spelling wrote it. Text is parsed
/// as ISO-8601 (`Z`, a `±HH:MM` offset, and fractional seconds are all
/// accepted). A numeric literal is epoch milliseconds — the unit every engine
/// reads an integer time literal as — and a fractional one contributes its
/// integer part, mirroring the columnar engine. `NULL` is left alone:
/// nullability is enforced elsewhere. Any other literal kind is refused
/// naming the column and the kind, because no instant can be read from it.
fn coerce_to_instant(column: &str, value: SqlValue, declared: &SqlDataType) -> Result<SqlValue> {
    let declared_name = instant_declared_name(declared);
    let tag = |at: NdbDateTime| match declared {
        SqlDataType::Timestamptz => SqlValue::Timestamptz(at),
        SqlDataType::Int64
        | SqlDataType::Float64
        | SqlDataType::String
        | SqlDataType::Bool
        | SqlDataType::Bytes
        | SqlDataType::Timestamp
        | SqlDataType::Decimal(_)
        | SqlDataType::Uuid
        | SqlDataType::Duration
        | SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => SqlValue::Timestamp(at),
    };
    match value {
        SqlValue::Null => Ok(SqlValue::Null),
        SqlValue::Timestamp(at) | SqlValue::Timestamptz(at) => Ok(tag(at)),
        SqlValue::String(s) => NdbDateTime::parse(&s)
            .map(tag)
            .ok_or_else(|| not_representable(column, &s, declared_name)),
        SqlValue::Int(millis) => NdbDateTime::from_millis(millis)
            .map(tag)
            .map_err(|_| not_representable(column, &millis.to_string(), declared_name)),
        SqlValue::Float(f) => whole_f64(f.trunc())
            .and_then(|millis| NdbDateTime::from_millis(millis).ok())
            .map(tag)
            .ok_or_else(|| not_representable(column, &f.to_string(), declared_name)),
        SqlValue::Decimal(d) => d
            .trunc()
            .to_i64()
            .and_then(|millis| NdbDateTime::from_millis(millis).ok())
            .map(tag)
            .ok_or_else(|| not_representable(column, &d.to_string(), declared_name)),
        SqlValue::Bool(_)
        | SqlValue::Bytes(_)
        | SqlValue::Uuid(_)
        | SqlValue::Array(_)
        | SqlValue::Object(_)
        | SqlValue::Geometry(_)
        | SqlValue::Duration(_) => Err(SqlError::TypeMismatch {
            detail: format!(
                "column '{column}': {} is not representable as {declared_name}",
                literal_kind(&value)
            ),
        }),
    }
}

/// Text column: a number, a boolean, a UUID, an instant or an interval becomes
/// its text, the assignment cast PostgreSQL applies storing one into `text`.
/// A row that keeps the number would group, sort and match `LIKE` as one.
/// Every other literal passes through.
fn coerce_to_text(value: SqlValue) -> SqlValue {
    match value {
        SqlValue::Uuid(u) => SqlValue::String(u),
        SqlValue::Bool(b) => SqlValue::String(b.to_string()),
        SqlValue::Int(n) => SqlValue::String(n.to_string()),
        SqlValue::Float(f) => SqlValue::String(f.to_string()),
        SqlValue::Decimal(d) => SqlValue::String(d.to_string()),
        SqlValue::Timestamp(at) | SqlValue::Timestamptz(at) => SqlValue::String(at.to_iso8601()),
        SqlValue::Duration(d) => SqlValue::String(d.to_pg_interval()),
        other => other,
    }
}

/// The declared type name an instant coercion error reports.
fn instant_declared_name(declared: &SqlDataType) -> &'static str {
    match declared {
        SqlDataType::Timestamptz => "TIMESTAMPTZ",
        SqlDataType::Int64
        | SqlDataType::Float64
        | SqlDataType::String
        | SqlDataType::Bool
        | SqlDataType::Bytes
        | SqlDataType::Timestamp
        | SqlDataType::Decimal(_)
        | SqlDataType::Uuid
        | SqlDataType::Duration
        | SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => "TIMESTAMP",
    }
}

/// The article-prefixed kind name an error names a refused literal by.
fn literal_kind(value: &SqlValue) -> &'static str {
    match value {
        SqlValue::Null => "null",
        SqlValue::Bool(_) => "a boolean",
        SqlValue::Int(_) => "an integer",
        SqlValue::Float(_) => "a float",
        SqlValue::Decimal(_) => "a decimal",
        SqlValue::String(_) => "text",
        SqlValue::Bytes(_) => "bytes",
        SqlValue::Uuid(_) => "a uuid",
        SqlValue::Object(_) => "an object",
        SqlValue::Array(_) => "an array",
        SqlValue::Timestamp(_) => "a timestamp",
        SqlValue::Timestamptz(_) => "a timestamptz",
        SqlValue::Geometry(_) => "a geometry",
        SqlValue::Duration(_) => "a duration",
    }
}

/// `Some(n)` when `f` is a whole number inside `i64`'s range.
fn whole_f64(f: f64) -> Option<i64> {
    (f.fract() == 0.0 && f >= i64::MIN as f64 && f <= i64::MAX as f64).then_some(f as i64)
}

/// Text that spells no value of a numeric column's type. PostgreSQL refuses
/// the same input with SQLSTATE `22P02` (`invalid_text_representation`).
fn invalid_text(type_name: &'static str, text: String) -> SqlError {
    SqlError::InvalidTextRepresentation { type_name, text }
}

fn not_representable(column: &str, value: &str, declared: &str) -> SqlError {
    SqlError::TypeMismatch {
        detail: format!("column '{column}': '{value}' is not representable as {declared}"),
    }
}

fn coerce_to_bytes(column: &str, value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::Bytes(_) | SqlValue::Null => Ok(value),
        SqlValue::String(s) if s.starts_with("\\x") || s.starts_with("\\X") => {
            nodedb_types::bytea_text::parse_bytea_text(&s)
                .map(SqlValue::Bytes)
                .ok_or_else(|| invalid_text("bytea", s))
        }
        // Preserve non-hex strings (such as base64 literals) so engine-level
        // coercion (`strict_format::coerce`) keeps its base64/raw-byte contract.
        SqlValue::String(s) => Ok(SqlValue::String(s)),
        other => Err(not_representable(column, &format!("{other:?}"), "BYTEA")),
    }
}

fn coerce_to_json(value: SqlValue) -> Result<SqlValue> {
    match value {
        SqlValue::String(s) => crate::params_composite::sql_value_from_json_text(&s)
            .map(json_numbers)
            .map_err(|_| invalid_text("json", s)),
        other => Ok(json_numbers(other)),
    }
}

/// `value` with each decimal an `f64` holds exactly as that float.
///
/// A SQL decimal prints in JSON as a string, so that its scale survives. A
/// number inside a JSON document has no scale, and `1.5` must print as the
/// number it is. A decimal past `f64` precision stays a decimal.
fn json_numbers(value: SqlValue) -> SqlValue {
    match value {
        SqlValue::Decimal(d) => match d.to_f64() {
            Some(f) if f.to_string().parse::<Decimal>().is_ok_and(|same| same == d) => {
                SqlValue::Float(f)
            }
            _ => SqlValue::Decimal(d),
        },
        SqlValue::Array(items) => SqlValue::Array(items.into_iter().map(json_numbers).collect()),
        SqlValue::Object(fields) => SqlValue::Object(
            fields
                .into_iter()
                .map(|(key, field)| (key, json_numbers(field)))
                .collect(),
        ),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(name: &str, data_type: SqlDataType) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn coerced(columns: &[ColumnInfo], name: &str, value: SqlValue) -> Result<SqlValue> {
        coerced_with_exemption(columns, name, value, None)
    }

    fn coerced_with_exemption(
        columns: &[ColumnInfo],
        name: &str,
        value: SqlValue,
        exempt_column: Option<&str>,
    ) -> Result<SqlValue> {
        let mut rows = vec![vec![(name.to_string(), value)]];
        coerce_rows_to_declared_types(columns, &mut rows, exempt_column, false)?;
        Ok(rows.remove(0).remove(0).1)
    }

    fn decimal(text: &str) -> SqlValue {
        SqlValue::Decimal(
            rust_decimal::Decimal::from_str_exact(text).expect("test decimal literal parses"),
        )
    }

    /// The failing case this module exists for: a fractional literal bound for
    /// a declared float column must reach storage as a number, not as the
    /// decimal's text form.
    #[test]
    fn fractional_literal_becomes_a_float_for_a_float_column() {
        let columns = [column("r", SqlDataType::Float64)];
        assert_eq!(
            coerced(&columns, "r", decimal("1.5")).expect("1.5 fits a float column"),
            SqlValue::Float(1.5)
        );
    }

    /// Integers are coerced by the same rule, in both directions: an integer
    /// literal in a float column widens, and an integer column keeps its
    /// `i64` untouched.
    #[test]
    fn integer_literals_follow_the_declared_family() {
        let columns = [
            column("r", SqlDataType::Float64),
            column("n", SqlDataType::Int64),
        ];
        assert_eq!(
            coerced(&columns, "r", SqlValue::Int(5)).expect("an integer fits a float column"),
            SqlValue::Float(5.0)
        );
        assert_eq!(
            coerced(&columns, "n", SqlValue::Int(5)).expect("an integer fits an integer column"),
            SqlValue::Int(5)
        );
    }

    /// A whole-numbered decimal or float is a valid integer; a fractional one
    /// is refused rather than truncated.
    #[test]
    fn integer_column_accepts_whole_numbers_and_refuses_fractions() {
        let columns = [column("n", SqlDataType::Int64)];
        assert_eq!(
            coerced(&columns, "n", decimal("3.0")).expect("3.0 is a whole number"),
            SqlValue::Int(3)
        );
        assert_eq!(
            coerced(&columns, "n", SqlValue::Float(4.0)).expect("4.0 is a whole number"),
            SqlValue::Int(4)
        );
        assert!(
            coerced(&columns, "n", decimal("1.5")).is_err(),
            "a fractional value must not be silently truncated into an INT column"
        );
    }

    /// Numeric text is parsed into the declared family; text that is not a
    /// number at all is an error rather than a stored string under a numeric
    /// wire type.
    #[test]
    fn numeric_strings_are_parsed_and_non_numeric_text_is_refused() {
        let columns = [
            column("r", SqlDataType::Float64),
            column("n", SqlDataType::Int64),
        ];
        assert_eq!(
            coerced(&columns, "r", SqlValue::String("2.25".into())).expect("numeric text parses"),
            SqlValue::Float(2.25)
        );
        assert_eq!(
            coerced(&columns, "n", SqlValue::String("7".into())).expect("numeric text parses"),
            SqlValue::Int(7)
        );
        assert!(coerced(&columns, "r", SqlValue::String("abc".into())).is_err());
    }

    /// NULL is untouched — nullability is enforced elsewhere, and this pass
    /// only fixes representation.
    #[test]
    fn null_passes_through_every_declared_type() {
        let columns = [
            column("r", SqlDataType::Float64),
            column("n", SqlDataType::Int64),
        ];
        assert_eq!(
            coerced(&columns, "r", SqlValue::Null).expect("null is not an error"),
            SqlValue::Null
        );
        assert_eq!(
            coerced(&columns, "n", SqlValue::Null).expect("null is not an error"),
            SqlValue::Null
        );
    }

    /// A plain `DECIMAL` column keeps its exact decimal with every digit.
    #[test]
    fn a_plain_decimal_column_keeps_every_digit() {
        let columns = [column("d", SqlDataType::Decimal(None))];
        assert_eq!(
            coerced(&columns, "d", decimal("1.5")).expect("decimal columns keep exact decimals"),
            decimal("1.5")
        );
        assert_eq!(
            coerced(&columns, "d", decimal("12345678901234567890.123456789"))
                .expect("a plain DECIMAL has no digit limit"),
            decimal("12345678901234567890.123456789")
        );
    }

    /// A number or boolean becomes text in a column declared as text only. A
    /// column that stores another type as text keeps it.
    #[test]
    fn a_number_is_text_in_a_text_column_only() {
        let mut undeclared = column("j", SqlDataType::String);
        undeclared.raw_type = Some("JSONB".into());
        let columns = [column("t", SqlDataType::String), undeclared];
        for (value, text) in [
            (SqlValue::Int(9), "9"),
            (SqlValue::Bool(true), "true"),
            (decimal("1.50"), "1.50"),
        ] {
            assert_eq!(
                coerced(&columns, "t", value.clone()).expect(text),
                SqlValue::String(text.into())
            );
            assert_eq!(coerced(&columns, "j", value.clone()).expect(text), value);
        }
    }

    #[test]
    fn json_text_holds_one_value_and_its_numbers() {
        let columns = [column("j", SqlDataType::Json)];
        let read = |text: &str| coerced(&columns, "j", SqlValue::String(text.into()));
        assert_eq!(read(" 1.5 ").expect("number"), SqlValue::Float(1.5));
        assert_eq!(
            read("12345678901234567890.5").expect("a number past f64"),
            decimal("12345678901234567890.5")
        );
        for text in ["2024-01-02", "{\"a\":1} x", "[1] [2]", ""] {
            assert!(read(text).is_err(), "{text}");
        }
    }

    fn decimal_5_2() -> SqlDataType {
        SqlDataType::Decimal(Some(DecimalTypmod::new(5, 2).expect("valid typmod")))
    }

    /// A `DECIMAL(5,2)` column rounds every numeric literal to two digits,
    /// half away from zero, as the strict and columnar encoders do.
    #[test]
    fn constrained_decimal_rounds_to_its_scale() {
        let columns = [column("d", decimal_5_2())];
        for (input, expected) in [
            (decimal("1.005"), "1.01"),
            (decimal("-1.005"), "-1.01"),
            (SqlValue::Int(7), "7.00"),
            (SqlValue::Float(2.5), "2.50"),
            (SqlValue::String("999.994".into()), "999.99"),
        ] {
            let label = format!("{input:?}");
            let got = coerced(&columns, "d", input).expect(&label);
            assert_eq!(got, decimal(expected), "{label}");
            let SqlValue::Decimal(d) = got else {
                panic!("{label}: expected a decimal");
            };
            assert_eq!(d.to_string(), expected, "{label} keeps scale 2");
        }
        assert_eq!(
            coerced(&columns, "d", SqlValue::Null).expect("null passes"),
            SqlValue::Null
        );
    }

    /// A value whose rounded integer part exceeds `p - s` digits is refused
    /// as `DecimalOutOfRange`, on `VALUES`, `SET` and a `DEFAULT` literal.
    #[test]
    fn constrained_decimal_past_precision_is_out_of_range() {
        let columns = [column("d", decimal_5_2())];
        for input in [
            decimal("123456.789"),
            decimal("999.995"),
            SqlValue::Int(1000),
        ] {
            let label = format!("{input:?}");
            let err = coerced(&columns, "d", input).expect_err(&label);
            assert!(
                matches!(err, SqlError::DecimalOutOfRange { ref column, .. } if column == "d"),
                "{label}: {err:?}"
            );
        }

        let mut assignments = vec![("d".to_string(), SqlExpr::Literal(decimal("123456.789")))];
        let err =
            coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
                .expect_err("SET past precision is refused");
        assert!(matches!(err, SqlError::DecimalOutOfRange { .. }), "{err:?}");

        let err = coerce_write_literal(&columns[0], decimal("123456.789"))
            .expect_err("a DEFAULT past precision is refused");
        assert!(matches!(err, SqlError::DecimalOutOfRange { .. }), "{err:?}");
    }

    /// Text that names no decimal is invalid text for the type, as in
    /// PostgreSQL.
    #[test]
    fn constrained_decimal_refuses_non_numeric_text() {
        let columns = [column("d", decimal_5_2())];
        let err = coerced(&columns, "d", SqlValue::String("abc".into())).expect_err("abc");
        assert!(
            matches!(
                err,
                SqlError::InvalidTextRepresentation {
                    type_name: "numeric",
                    ..
                }
            ),
            "{err:?}"
        );
    }

    /// Text that names no number is invalid text for an integer or float
    /// column, as in PostgreSQL.
    #[test]
    fn numeric_columns_refuse_non_numeric_text_as_invalid_text() {
        let columns = [
            column("n", SqlDataType::Int64),
            column("r", SqlDataType::Float64),
        ];
        for (name, type_name) in [("n", "integer"), ("r", "double precision")] {
            let err =
                coerced(&columns, name, SqlValue::String("x".into())).expect_err("x is no number");
            assert!(
                matches!(err, SqlError::InvalidTextRepresentation { type_name: t, .. } if t == type_name),
                "{name}: {err:?}"
            );
        }
    }

    /// `2020-03-05T10:00:00Z` as microseconds since the Unix epoch.
    const EARLY_MICROS: i64 = 1_583_402_400_000_000;

    fn early() -> NdbDateTime {
        NdbDateTime::from_micros(EARLY_MICROS)
    }

    /// A typed literal keeps its instant and takes the declared tag, in both
    /// directions.
    #[test]
    fn typed_instant_literals_are_retagged_to_the_declared_kind() {
        let columns = [
            column("at", SqlDataType::Timestamp),
            column("at_tz", SqlDataType::Timestamptz),
        ];
        assert_eq!(
            coerced(&columns, "at", SqlValue::Timestamptz(early()))
                .expect("a typed instant fits a TIMESTAMP column"),
            SqlValue::Timestamp(early())
        );
        assert_eq!(
            coerced(&columns, "at_tz", SqlValue::Timestamp(early()))
                .expect("a typed instant fits a TIMESTAMPTZ column"),
            SqlValue::Timestamptz(early())
        );
    }

    /// Text is parsed as ISO-8601: a `Z` suffix, an offset, and fractional
    /// seconds all resolve to the one instant, and the offset shifts it.
    #[test]
    fn text_literals_are_parsed_to_the_instant_they_spell() {
        let columns = [column("at", SqlDataType::Timestamp)];
        for spelling in [
            "2020-03-05 10:00:00",
            "2020-03-05T10:00:00Z",
            "2020-03-05T10:00:00.000000Z",
            "2020-03-05T15:30:00+05:30",
        ] {
            assert_eq!(
                coerced(&columns, "at", SqlValue::String(spelling.into()))
                    .unwrap_or_else(|e| panic!("{spelling} parses: {e}")),
                SqlValue::Timestamp(early()),
                "{spelling}"
            );
        }
    }

    /// Text that spells no instant is refused, and the error names the
    /// column and the literal.
    #[test]
    fn non_datetime_text_is_refused_naming_the_column_and_literal() {
        let columns = [column("created_at", SqlDataType::Timestamp)];
        let err = coerced(
            &columns,
            "created_at",
            SqlValue::String("not a date".into()),
        )
        .expect_err("non-datetime text must be refused");
        let detail = err.to_string();
        assert!(
            detail.contains("created_at") && detail.contains("not a date"),
            "error must name the column and the literal: {detail}"
        );
    }

    /// An integer literal is epoch milliseconds; a fractional literal
    /// contributes its integer part.
    #[test]
    fn numeric_literals_are_epoch_milliseconds() {
        let columns = [
            column("at", SqlDataType::Timestamp),
            column("at_tz", SqlDataType::Timestamptz),
        ];
        assert_eq!(
            coerced(&columns, "at", SqlValue::Int(1_583_402_400_000))
                .expect("an integer is epoch milliseconds"),
            SqlValue::Timestamp(early())
        );
        assert_eq!(
            coerced(&columns, "at_tz", SqlValue::Int(1_583_402_400_000))
                .expect("an integer is epoch milliseconds"),
            SqlValue::Timestamptz(early())
        );
        assert_eq!(
            coerced(&columns, "at", SqlValue::Float(1_583_402_400_000.7))
                .expect("a float contributes its integer part"),
            SqlValue::Timestamp(early())
        );
        assert_eq!(
            coerced(&columns, "at", decimal("1583402400000.9"))
                .expect("a decimal contributes its integer part"),
            SqlValue::Timestamp(early())
        );
    }

    /// A numeric literal whose milliseconds overflow the instant's range, or
    /// that is not a finite number, is refused rather than wrapped.
    #[test]
    fn out_of_range_numeric_literals_are_refused() {
        let columns = [column("at", SqlDataType::Timestamp)];
        assert!(coerced(&columns, "at", SqlValue::Int(i64::MAX)).is_err());
        assert!(coerced(&columns, "at", SqlValue::Float(f64::NAN)).is_err());
        assert!(coerced(&columns, "at", SqlValue::Float(f64::INFINITY)).is_err());
        assert!(coerced(&columns, "at", decimal("99999999999999999999999")).is_err());
    }

    /// NULL is untouched, and every literal kind that carries no instant is
    /// refused with an error naming the column and the kind.
    #[test]
    fn null_passes_and_non_instant_kinds_are_refused() {
        let columns = [column("created_at", SqlDataType::Timestamptz)];
        assert_eq!(
            coerced(&columns, "created_at", SqlValue::Null).expect("null is not an error"),
            SqlValue::Null
        );
        for (literal, kind) in [
            (SqlValue::Bool(true), "a boolean"),
            (SqlValue::Bytes(vec![1, 2]), "bytes"),
            (SqlValue::Array(vec![SqlValue::Int(1)]), "an array"),
        ] {
            let err = coerced(&columns, "created_at", literal)
                .expect_err("a literal with no instant must be refused");
            let detail = err.to_string();
            assert!(
                detail.contains("created_at") && detail.contains(kind),
                "error must name the column and the kind: {detail}"
            );
        }
    }

    /// `SET at = <literal>` runs the same instant coercion as `VALUES`.
    #[test]
    fn assignments_coerce_instants() {
        let columns = [column("at", SqlDataType::Timestamp)];
        let mut assignments = vec![(
            "at".to_string(),
            SqlExpr::Literal(SqlValue::Int(1_583_402_400_000)),
        )];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("an integer assignment is epoch milliseconds");
        match &assignments[0].1 {
            SqlExpr::Literal(value) => assert_eq!(*value, SqlValue::Timestamp(early())),
            other => panic!("expected a literal assignment, got {other:?}"),
        }
    }

    /// The primary key keeps its literal exactly as written even when its
    /// declared type would otherwise re-type it: the engines derive a row's
    /// identity from the literal's own rendering on both the write and the
    /// read side, so coercing one side would make the row unfindable.
    #[test]
    fn the_primary_key_column_is_exempt() {
        let columns = [
            column("id", SqlDataType::Int64),
            column("n", SqlDataType::Int64),
        ];
        assert_eq!(
            coerced_with_exemption(&columns, "id", decimal("5.0"), Some("id"))
                .expect("an exempt key is never re-typed"),
            decimal("5.0")
        );
        // The exemption is by name and applies to that column only — a
        // non-key column of the same declared type still coerces.
        assert_eq!(
            coerced_with_exemption(&columns, "n", decimal("5.0"), Some("id"))
                .expect("5.0 is a whole number"),
            SqlValue::Int(5)
        );
    }

    /// An instant-typed primary key is not exempt: it coerces to a typed
    /// instant like any other `TIMESTAMP` / `TIMESTAMPTZ` column.
    #[test]
    fn an_instant_typed_primary_key_column_is_not_exempt() {
        let columns = [
            column("pk_at", SqlDataType::Timestamp),
            column("n", SqlDataType::Int64),
        ];
        assert_eq!(
            coerced_with_exemption(
                &columns,
                "pk_at",
                SqlValue::Int(1_583_402_400_000),
                Some("pk_at")
            )
            .expect("an instant-typed pk is still coerced"),
            SqlValue::Timestamp(early())
        );
    }

    /// A decimal primary key is not exempt: numeric text and rounded literals
    /// coerce to the stored decimal so canonical key text matches both sides.
    #[test]
    fn a_decimal_primary_key_column_is_not_exempt() {
        let columns = [
            column("k", decimal_5_2()),
            column("plain", SqlDataType::Decimal(None)),
        ];
        assert_eq!(
            coerced_with_exemption(&columns, "k", SqlValue::Int(1), Some("k"))
                .expect("int fits DECIMAL(5,2)"),
            decimal("1.00")
        );
        assert_eq!(
            coerced_with_exemption(&columns, "k", decimal("1.004"), Some("k"))
                .expect("1.004 rounds to 1.00"),
            decimal("1.00")
        );
        assert_eq!(
            coerced_with_exemption(&columns, "k", SqlValue::String("1.00".into()), Some("k"))
                .expect("numeric text coerces"),
            decimal("1.00")
        );
        assert_eq!(
            coerced_with_exemption(
                &columns,
                "plain",
                SqlValue::String("1.50".into()),
                Some("plain")
            )
            .expect("plain decimal pk coerces text"),
            decimal("1.50")
        );
        let mut pk = column("k", decimal_5_2());
        pk.is_primary_key = true;
        assert_eq!(
            coerce_write_literal(&pk, SqlValue::Int(1)).expect("write literal coerces"),
            decimal("1.00")
        );
    }

    /// `SET pk = <literal>` carries the same exemption, and a non-key
    /// assignment beside it is still coerced.
    #[test]
    fn assignments_honour_the_primary_key_exemption() {
        let columns = [
            column("id", SqlDataType::Float64),
            column("r", SqlDataType::Float64),
        ];
        let mut assignments = vec![
            ("id".to_string(), SqlExpr::Literal(decimal("1.5"))),
            ("r".to_string(), SqlExpr::Literal(decimal("1.5"))),
        ];
        coerce_assignments_to_declared_types(&columns, &mut assignments, Some("id"), &crs(), false)
            .expect("both assignments are representable");
        let literal = |expr: &SqlExpr| match expr {
            SqlExpr::Literal(value) => value.clone(),
            other => panic!("expected a literal assignment, got {other:?}"),
        };
        assert_eq!(literal(&assignments[0].1), decimal("1.5"));
        assert_eq!(literal(&assignments[1].1), SqlValue::Float(1.5));
    }

    /// The public write-side entry coerces, then range-checks: a numeric
    /// literal on a TIMESTAMP column becomes the instant, text that spells
    /// no instant is refused naming the column, and an integer past the
    /// declared SMALLINT width is refused naming the column.
    #[test]
    fn write_literal_coerces_then_range_checks() {
        let at = column("at", SqlDataType::Timestamp);
        assert_eq!(
            coerce_write_literal(&at, SqlValue::Int(1_583_402_400_000))
                .expect("an integer is epoch milliseconds"),
            SqlValue::Timestamp(early())
        );
        let err = coerce_write_literal(&at, SqlValue::String("not a date".into()))
            .expect_err("text with no instant is refused");
        assert!(err.to_string().contains("'at'"), "{err}");

        let mut small = column("s", SqlDataType::Int64);
        small.int_width = Some(nodedb_types::columnar::IntWidth::I16);
        assert_eq!(
            coerce_write_literal(&small, SqlValue::Int(7)).expect("7 fits SMALLINT"),
            SqlValue::Int(7)
        );
        let err = coerce_write_literal(&small, SqlValue::Int(999_999))
            .expect_err("999999 does not fit SMALLINT");
        assert!(
            matches!(err, SqlError::IntegerOutOfRange { ref column, .. } if column == "s"),
            "{err}"
        );
    }

    /// The write-side entry keeps the primary key as written, like every
    /// `VALUES` and `SET` path.
    #[test]
    fn write_literal_exempts_the_primary_key() {
        let mut id = column("id", SqlDataType::Int64);
        id.is_primary_key = true;
        assert_eq!(
            coerce_write_literal(&id, decimal("5.0")).expect("an exempt key is never re-typed"),
            decimal("5.0")
        );
    }

    /// An instant-typed primary key coerces on `coerce_write_literal` too.
    #[test]
    fn write_literal_coerces_an_instant_typed_primary_key() {
        let mut pk_at = column("pk_at", SqlDataType::Timestamp);
        pk_at.is_primary_key = true;
        assert_eq!(
            coerce_write_literal(&pk_at, SqlValue::Int(1_583_402_400_000))
                .expect("an instant-typed pk is still coerced"),
            SqlValue::Timestamp(early())
        );
    }

    /// A column the catalog does not declare (the KV `key`/`value`
    /// convention, a `ttl` pseudo-column) is left exactly as written.
    #[test]
    fn undeclared_columns_are_left_alone() {
        let columns = [column("r", SqlDataType::Float64)];
        assert_eq!(
            coerced(&columns, "ttl", decimal("1.5")).expect("undeclared columns are untouched"),
            decimal("1.5")
        );
    }

    fn fractional_vector() -> SqlValue {
        SqlValue::Array(vec![decimal("0.1"), SqlValue::Int(2), decimal("0.3")])
    }

    fn float_vector() -> SqlValue {
        SqlValue::Array(vec![
            SqlValue::Float(0.1),
            SqlValue::Float(2.0),
            SqlValue::Float(0.3),
        ])
    }

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    /// The `ARRAY[...]` expression an assignment resolves to, one literal
    /// element per item of `value`.
    fn array_expr(value: SqlValue) -> SqlExpr {
        let SqlValue::Array(items) = value else {
            panic!("expected an array value, got {value:?}");
        };
        SqlExpr::ArrayLiteral(items.into_iter().map(SqlExpr::Literal).collect())
    }

    /// The failing case from a strict `VECTOR(2)` column:
    /// `SET emb = ARRAY[0.0, 1.0]` reaches storage as floats, not decimals.
    #[test]
    fn an_array_assignment_on_a_vector_column_folds_to_floats() {
        let columns = [column("emb", SqlDataType::Vector(2))];
        let mut assignments = vec![(
            "emb".to_string(),
            array_expr(SqlValue::Array(vec![decimal("0.0"), decimal("1.0")])),
        )];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("SET ARRAY[0.0, 1.0] coerces");
        assert!(
            matches!(
                &assignments[0].1,
                SqlExpr::Literal(SqlValue::Array(items))
                    if *items == [SqlValue::Float(0.0), SqlValue::Float(1.0)]
            ),
            "{:?}",
            assignments[0].1
        );
    }

    /// A text element in `SET emb = ARRAY[...]` is refused with the typed
    /// vector error a `VALUES` row gives.
    #[test]
    fn an_array_assignment_refuses_a_text_element_as_values_does() {
        let columns = [column("emb", SqlDataType::Vector(2))];
        let value = SqlValue::Array(vec![decimal("0.1"), SqlValue::String("abc".into())]);
        let values_err = coerced(&columns, "emb", value.clone()).expect_err("VALUES refuses");
        let mut assignments = vec![("emb".to_string(), array_expr(value))];
        let set_err =
            coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
                .expect_err("SET refuses");
        assert!(
            matches!(
                set_err,
                SqlError::VectorElementNotNumeric { ref column, dim: 2, .. } if column == "emb"
            ),
            "{set_err}"
        );
        assert_eq!(set_err.to_string(), values_err.to_string());
    }

    /// The element count is the engine's check, on `VALUES` and `SET` alike.
    /// A three-element array for `VECTOR(2)` passes both paths as the same
    /// float array, so both reach the engine's one dimension error.
    #[test]
    fn a_mismatched_dimension_array_takes_the_values_path() {
        let columns = [column("emb", SqlDataType::Vector(2))];
        let values = coerced(&columns, "emb", fractional_vector()).expect("VALUES passes");
        let mut assignments = vec![("emb".to_string(), array_expr(fractional_vector()))];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("SET passes");
        assert!(matches!(&assignments[0].1, SqlExpr::Literal(v) if *v == values));
    }

    /// A negated literal folds and coerces, as in a `VALUES` row.
    #[test]
    fn a_negated_literal_assignment_folds_and_coerces() {
        let columns = [column("r", SqlDataType::Float64)];
        let mut assignments = vec![(
            "r".to_string(),
            SqlExpr::UnaryOp {
                op: crate::types::UnaryOp::Neg,
                expr: Box::new(SqlExpr::Literal(decimal("1.5"))),
            },
        )];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("SET -1.5 coerces");
        assert!(matches!(
            &assignments[0].1,
            SqlExpr::Literal(SqlValue::Float(f)) if *f == -1.5
        ));
    }

    /// `SET n = n + 1` reads the row, so it stays an expression for the
    /// engine.
    #[test]
    fn a_computed_assignment_stays_an_expression() {
        let columns = [column("n", SqlDataType::Int64)];
        let computed = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column {
                table: None,
                name: "n".into(),
            }),
            op: crate::types::BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        };
        let mut assignments = vec![("n".to_string(), computed)];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("a computed assignment is not an error");
        assert!(
            matches!(
                &assignments[0].1,
                SqlExpr::BinaryOp { left, op: crate::types::BinaryOp::Add, right }
                    if matches!(left.as_ref(), SqlExpr::Column { name, .. } if name == "n")
                        && matches!(right.as_ref(), SqlExpr::Literal(SqlValue::Int(1)))
            ),
            "{:?}",
            assignments[0].1
        );
    }

    /// The primary key keeps its array expression as written.
    #[test]
    fn an_exempt_key_assignment_is_not_folded() {
        let columns = [column("id", SqlDataType::Vector(3))];
        let mut assignments = vec![("id".to_string(), array_expr(fractional_vector()))];
        coerce_assignments_to_declared_types(&columns, &mut assignments, Some("id"), &crs(), false)
            .expect("an exempt key is never re-typed");
        assert!(
            matches!(&assignments[0].1, SqlExpr::ArrayLiteral(items) if items.len() == 3),
            "{:?}",
            assignments[0].1
        );
    }

    /// A strict or KV `VECTOR(3)` column turns every element into a float on
    /// the `VALUES`, `SET`, and DEFAULT paths alike.
    #[test]
    fn a_typed_vector_column_coerces_its_elements_to_floats() {
        let columns = [column("embedding", SqlDataType::Vector(3))];
        assert_eq!(
            coerced(&columns, "embedding", fractional_vector()).expect("VALUES coerces"),
            float_vector()
        );

        let mut assignments = vec![(
            "embedding".to_string(),
            SqlExpr::Literal(fractional_vector()),
        )];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("SET coerces");
        assert!(matches!(
            &assignments[0].1,
            SqlExpr::Literal(value) if *value == float_vector()
        ));

        // `SET embedding = ARRAY[...]` resolves to an array expression, not a
        // literal. It folds and coerces as the `VALUES` row does.
        let mut assignments = vec![("embedding".to_string(), array_expr(fractional_vector()))];
        coerce_assignments_to_declared_types(&columns, &mut assignments, None, &crs(), false)
            .expect("SET ARRAY[...] coerces");
        assert!(matches!(
            &assignments[0].1,
            SqlExpr::Literal(value) if *value == float_vector()
        ));

        assert_eq!(
            coerce_write_literal(&columns[0], fractional_vector()).expect("DEFAULT coerces"),
            float_vector()
        );
    }

    /// A schemaless or columnar-family `VECTOR(3)` column advertises text,
    /// and still takes the vector rule from its declared type text.
    #[test]
    fn a_text_advertised_vector_column_coerces_from_its_declared_text() {
        let mut embedding = column("embedding", SqlDataType::String);
        embedding.raw_type = Some("VECTOR(3)".to_string());
        assert_eq!(
            coerced(
                std::slice::from_ref(&embedding),
                "embedding",
                fractional_vector()
            )
            .expect("VALUES coerces"),
            float_vector()
        );
    }

    /// A text element is refused with the typed vector error naming the
    /// column, on every engine's write path.
    #[test]
    fn a_vector_column_refuses_a_text_element() {
        let columns = [column("embedding", SqlDataType::Vector(2))];
        let value = SqlValue::Array(vec![decimal("0.1"), SqlValue::String("abc".into())]);
        let err = coerced(&columns, "embedding", value).expect_err("text is not a number");
        assert!(
            matches!(
                err,
                SqlError::VectorElementNotNumeric { ref column, dim: 2, .. } if column == "embedding"
            ),
            "{err}"
        );
    }

    /// A UUID or an instant written to a text column is stored as its
    /// PostgreSQL text. A UUID column keeps the typed UUID.
    #[test]
    fn text_becomes_the_boolean_uuid_or_interval_it_spells() {
        let columns = [
            column("b", SqlDataType::Bool),
            column("u", SqlDataType::Uuid),
            column("d", SqlDataType::Duration),
        ];
        let text = |s: &str| SqlValue::String(s.into());
        for (name, spelled, expected) in [
            ("b", "yes", SqlValue::Bool(true)),
            (
                "u",
                "550E8400-E29B-41D4-A716-446655440000",
                SqlValue::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "d",
                "2 hours",
                SqlValue::Duration(nodedb_types::NdbDuration::from_hours(2).unwrap()),
            ),
        ] {
            assert_eq!(
                coerced(&columns, name, text(spelled)).expect(spelled),
                expected
            );
            assert!(matches!(
                coerced(&columns, name, text("maybe")),
                Err(SqlError::InvalidTextRepresentation { text, .. }) if text == "maybe"
            ));
        }
    }

    #[test]
    fn a_uuid_or_instant_into_a_text_column_is_its_text() {
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        let columns = [
            column("note", SqlDataType::String),
            column("uid", SqlDataType::Uuid),
        ];
        assert_eq!(
            coerced(&columns, "note", SqlValue::Uuid(uuid.into())).expect("uuid to text"),
            SqlValue::String(uuid.into())
        );
        assert_eq!(
            coerced(&columns, "note", SqlValue::Timestamptz(early())).expect("instant to text"),
            SqlValue::String(early().to_iso8601())
        );
        assert_eq!(
            coerced(
                &columns,
                "note",
                SqlValue::Duration(nodedb_types::NdbDuration::from_hours(2).unwrap())
            )
            .expect("duration to text"),
            SqlValue::String("02:00:00".into())
        );
        assert_eq!(
            coerced(&columns, "uid", SqlValue::Uuid(uuid.into())).expect("uuid stays"),
            SqlValue::Uuid(uuid.into())
        );
    }

    #[test]
    fn bytea_and_json_text_literals_coerce_at_plan_time() {
        let columns = [
            column("b", SqlDataType::Bytes),
            column("j", SqlDataType::Json),
        ];
        assert_eq!(
            coerced(&columns, "b", SqlValue::String("\\x6162".into())).expect("bytea hex"),
            SqlValue::Bytes(vec![0x61, 0x62])
        );
        assert!(matches!(
            coerced(&columns, "b", SqlValue::String("\\xzz".into())),
            Err(SqlError::InvalidTextRepresentation {
                type_name: "bytea",
                ..
            })
        ));
        assert_eq!(
            coerced(&columns, "j", SqlValue::String("\"hello\"".into())).expect("json scalar"),
            SqlValue::String("hello".into())
        );
        assert!(matches!(
            coerced(&columns, "j", SqlValue::String("{bad".into())),
            Err(SqlError::InvalidTextRepresentation {
                type_name: "json",
                ..
            })
        ));
    }

    #[test]
    fn uuid_bytea_and_duration_primary_keys_coerce_to_canonical_values() {
        let columns = [
            column("u", SqlDataType::Uuid),
            column("b", SqlDataType::Bytes),
            column("d", SqlDataType::Duration),
        ];
        assert_eq!(
            coerced_with_exemption(
                &columns,
                "u",
                SqlValue::String("550E8400-E29B-41D4-A716-446655440000".into()),
                Some("u"),
            )
            .expect("uppercase uuid pk coerces"),
            SqlValue::Uuid("550e8400-e29b-41d4-a716-446655440000".into())
        );
        assert_eq!(
            coerced_with_exemption(&columns, "b", SqlValue::String("\\x0A0B".into()), Some("b"),)
                .expect("uppercase bytea hex pk coerces"),
            SqlValue::Bytes(vec![0x0a, 0x0b])
        );
        assert_eq!(
            coerced_with_exemption(&columns, "d", SqlValue::String("1 hour".into()), Some("d"))
                .expect("duration text pk coerces"),
            SqlValue::Duration(nodedb_types::NdbDuration::from_hours(1).unwrap())
        );
        assert!(matches!(
            coerced(&columns, "u", SqlValue::String("not-a-uuid".into())),
            Err(SqlError::InvalidTextRepresentation {
                type_name: "uuid",
                ..
            })
        ));
        assert!(matches!(
            coerced(&columns, "d", SqlValue::String("not-an-interval".into())),
            Err(SqlError::InvalidTextRepresentation {
                type_name: "interval",
                ..
            })
        ));
    }
}
