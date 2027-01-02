// SPDX-License-Identifier: Apache-2.0

//! The type a comparison operand has at plan time.
//!
//! An operand is one of three kinds:
//!
//! - `Unknown`: the plan holds no type for it. Examples are a schemaless
//!   field, a NULL literal, a function call and a structured value. The
//!   runtime comparison decides such a pair.
//! - `Untyped`: a bare string literal, PostgreSQL's `unknown` type. It takes
//!   the type of the operand it is compared with.
//! - `Typed`: a value whose PostgreSQL type the plan knows.

use nodedb_query::CastType;
use nodedb_query::cast::IntWidth;
use nodedb_types::columnar::{ColumnType, FloatWidth};

use crate::resolver::ColumnScope;
use crate::resolver::expr::int_width_of;
use crate::types::{BinaryOp, ColumnInfo, SqlDataType, SqlExpr, SqlValue, UnaryOp};

/// The family a typed operand compares within. Two typed operands compare
/// only when they share a family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompareClass {
    /// `smallint`, `integer`, `bigint`, `real`, `double precision`, `numeric`.
    Numeric,
    /// `text`.
    Text,
    /// `boolean`.
    Bool,
    /// `timestamp` and `timestamptz`.
    Instant,
    /// `uuid`.
    Uuid,
    /// `bytea`.
    Bytes,
    /// `interval`.
    Interval,
    /// `ulid`.
    Ulid,
    /// `anyarray`.
    Array,
    /// `jsonb`.
    Json,
    /// `geometry`.
    Geometry,
}

/// A typed operand: its family and its PostgreSQL type name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgType {
    pub class: CompareClass,
    /// The PostgreSQL type name an error message reports.
    pub name: &'static str,
    /// The cast an untyped literal compared with this type reads through.
    /// `None` for a type whose literal reads through its own parser.
    pub cast: Option<CastType>,
}

/// The plan-time type of a comparison operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperandType {
    Unknown,
    Untyped,
    Typed(PgType),
}

const fn pg_type(class: CompareClass, name: &'static str, cast: Option<CastType>) -> PgType {
    PgType { class, name, cast }
}

pub(super) const PG_BOOLEAN: PgType = pg_type(CompareClass::Bool, "boolean", Some(CastType::Bool));
pub(super) const PG_TEXT: PgType = pg_type(CompareClass::Text, "text", Some(CastType::String));
pub(super) const PG_NUMERIC: PgType = pg_type(
    CompareClass::Numeric,
    "numeric",
    Some(CastType::Decimal(None)),
);
pub(super) const PG_FLOAT8: PgType = pg_type(
    CompareClass::Numeric,
    "double precision",
    Some(CastType::Float),
);
pub(super) const PG_TIMESTAMP: PgType = pg_type(
    CompareClass::Instant,
    "timestamp without time zone",
    Some(CastType::Timestamp),
);
pub(super) const PG_TIMESTAMPTZ: PgType = pg_type(
    CompareClass::Instant,
    "timestamp with time zone",
    Some(CastType::Timestamptz),
);
pub(super) const PG_UUID: PgType = pg_type(CompareClass::Uuid, "uuid", Some(CastType::Uuid));
pub(super) const PG_BYTEA: PgType = pg_type(CompareClass::Bytes, "bytea", None);
pub(super) const PG_INTERVAL: PgType = pg_type(CompareClass::Interval, "interval", None);
pub(super) const PG_ULID: PgType = pg_type(CompareClass::Ulid, "ulid", None);
pub(super) const PG_ARRAY: PgType = pg_type(CompareClass::Array, "anyarray", None);
pub(super) const PG_JSONB: PgType = pg_type(CompareClass::Json, "jsonb", None);
pub(super) const PG_GEOMETRY: PgType = pg_type(CompareClass::Geometry, "geometry", None);

pub(super) const BOOLEAN: OperandType = OperandType::Typed(PG_BOOLEAN);
pub(super) const TEXT: OperandType = OperandType::Typed(PG_TEXT);
pub(super) const NUMERIC: OperandType = OperandType::Typed(PG_NUMERIC);
pub(super) const FLOAT8: OperandType = OperandType::Typed(PG_FLOAT8);
pub(super) const TIMESTAMP: OperandType = OperandType::Typed(PG_TIMESTAMP);
pub(super) const TIMESTAMPTZ: OperandType = OperandType::Typed(PG_TIMESTAMPTZ);
pub(super) const UUID: OperandType = OperandType::Typed(PG_UUID);
pub(super) const BYTEA: OperandType = OperandType::Typed(PG_BYTEA);
pub(super) const INTERVAL: OperandType = OperandType::Typed(PG_INTERVAL);
pub(super) const ULID: OperandType = OperandType::Typed(PG_ULID);
pub(super) const ARRAY: OperandType = OperandType::Typed(PG_ARRAY);
pub(super) const JSONB: OperandType = OperandType::Typed(PG_JSONB);
pub(super) const GEOMETRY: OperandType = OperandType::Typed(PG_GEOMETRY);

/// The PostgreSQL integer type of `width`.
pub(super) fn pg_integer(width: IntWidth) -> PgType {
    let cast = match width {
        IntWidth::Int2 => CastType::Int2,
        IntWidth::Int4 => CastType::Int4,
        IntWidth::Int8 => CastType::Int,
    };
    pg_type(CompareClass::Numeric, width.type_name(), Some(cast))
}

/// The integer type of `width`.
pub(super) fn integer(width: IntWidth) -> OperandType {
    OperandType::Typed(pg_integer(width))
}

/// The plan-time type of `expr` in `scope`.
pub fn operand_type(expr: &SqlExpr, scope: &ColumnScope<'_>) -> OperandType {
    match expr {
        SqlExpr::Literal(value) => literal_type(value),
        SqlExpr::Column { table, name } => scope
            .declared_column_with_engine(table.as_deref(), name)
            .map_or(OperandType::Unknown, |(engine, col)| {
                if engine.is_some_and(|engine| is_synthesized_schemaless_pk(engine, col)) {
                    OperandType::Unknown
                } else {
                    column_type(col)
                }
            }),
        SqlExpr::Cast { to_type, .. } => cast_target_type(to_type),
        SqlExpr::BinaryOp { left, op, right } => binary_type(expr, left, *op, right, scope),
        SqlExpr::UnaryOp {
            op: UnaryOp::Not, ..
        }
        | SqlExpr::IsNull { .. }
        | SqlExpr::InList { .. }
        | SqlExpr::QuantifiedCompare { .. }
        | SqlExpr::Between { .. }
        | SqlExpr::Like { .. } => BOOLEAN,
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr: inner,
        } => match operand_type(inner, scope) {
            typed @ OperandType::Typed(PgType {
                class: CompareClass::Numeric | CompareClass::Interval,
                ..
            }) => typed,
            OperandType::Typed(_) | OperandType::Untyped | OperandType::Unknown => {
                OperandType::Unknown
            }
        },
        SqlExpr::Case {
            when_then,
            else_expr,
            ..
        } => case_type(
            when_then
                .iter()
                .map(|(_, then)| then)
                .chain(else_expr.as_deref()),
            scope,
        ),
        SqlExpr::Function { name, args, .. } => {
            if name.eq_ignore_ascii_case("coalesce")
                || name.eq_ignore_ascii_case("greatest")
                || name.eq_ignore_ascii_case("least")
            {
                case_type(args.iter(), scope)
            } else if name.eq_ignore_ascii_case("nullif") {
                args.first()
                    .map_or(OperandType::Unknown, |first| operand_type(first, scope))
            } else if name.eq_ignore_ascii_case("min") || name.eq_ignore_ascii_case("max") {
                args.first().map_or(OperandType::Unknown, |first| {
                    match operand_type(first, scope) {
                        typed @ OperandType::Typed(_) => typed,
                        OperandType::Untyped | OperandType::Unknown => OperandType::Unknown,
                    }
                })
            } else {
                OperandType::Unknown
            }
        }
        SqlExpr::ArrayLiteral(_) => ARRAY,
        SqlExpr::Subquery(_) | SqlExpr::Wildcard => OperandType::Unknown,
    }
}

/// The type of a literal. A bare string is untyped. NULL and a structured
/// value carry no comparison type.
pub fn literal_type(value: &SqlValue) -> OperandType {
    match value {
        SqlValue::Int(i) => integer(IntWidth::of_literal(*i)),
        SqlValue::Float(_) => FLOAT8,
        SqlValue::Decimal(_) => NUMERIC,
        SqlValue::String(_) => OperandType::Untyped,
        SqlValue::Bool(_) => BOOLEAN,
        SqlValue::Bytes(_) => BYTEA,
        SqlValue::Uuid(_) => UUID,
        SqlValue::Timestamp(_) => TIMESTAMP,
        SqlValue::Timestamptz(_) => TIMESTAMPTZ,
        SqlValue::Duration(_) => INTERVAL,
        SqlValue::Null | SqlValue::Array(_) | SqlValue::Object(_) | SqlValue::Geometry(_) => {
            OperandType::Unknown
        }
    }
}

/// Whether `column` is a synthesized `DocumentSchemaless` primary key
/// (`id` generated when the collection declares no explicit `id` column).
///
/// Explicit `TEXT PRIMARY KEY` declarations carry `raw_type: Some(...)` on
/// schemaless collections (and use non-schemaless engines on strict/kv/columnar),
/// so they keep `TEXT` and reject integer comparisons with `42883`.
fn is_synthesized_schemaless_pk(engine: crate::types::EngineType, column: &ColumnInfo) -> bool {
    engine == crate::types::EngineType::DocumentSchemaless
        && column.is_primary_key
        && column.data_type == SqlDataType::String
        && column.raw_type.is_none()
}

/// The type of a declared column.
///
/// A JSON, vector or geometry column, and a column of no known type, carry
/// no comparison type: the runtime comparison decides them.
pub fn column_type(column: &ColumnInfo) -> OperandType {
    if crate::planner::declared_vector_coerce::declared_vector_dim(column).is_some() {
        return OperandType::Unknown;
    }
    match column.data_type {
        SqlDataType::String => TEXT,
        SqlDataType::Int64 => integer(column.int_width.map_or(IntWidth::Int8, IntWidth::from)),
        SqlDataType::Float64 => match column.float_width {
            Some(FloatWidth::F32) => OperandType::Typed(pg_type(
                CompareClass::Numeric,
                "real",
                Some(CastType::Float),
            )),
            Some(FloatWidth::F64) | None => FLOAT8,
        },
        SqlDataType::Decimal(_) => NUMERIC,
        SqlDataType::Bool => BOOLEAN,
        SqlDataType::Bytes => BYTEA,
        SqlDataType::Timestamp => TIMESTAMP,
        SqlDataType::Timestamptz => TIMESTAMPTZ,
        SqlDataType::Uuid => UUID,
        SqlDataType::Duration => INTERVAL,
        SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => OperandType::Unknown,
    }
}

/// Whether `column` is declared `JSON` or `JSONB`. A typed schema holds the
/// type itself. The other engines store the document as text and keep the
/// declared name.
pub(crate) fn is_json_column(column: &ColumnInfo) -> bool {
    match column.raw_type.as_deref() {
        Some(declared) => ColumnType::from_declared_type(declared) == Some(ColumnType::Json),
        None => column.data_type == SqlDataType::Json,
    }
}

/// The type of `column` beside another query's column. A comparison leaves a
/// document to the run time, and a pairing of columns has to name it.
pub(super) fn paired_column_type(column: &ColumnInfo) -> OperandType {
    if is_json_column(column) {
        OperandType::Typed(PG_JSONB)
    } else {
        column_type(column)
    }
}

/// The type a `CAST(... AS to_type)` gives. A cast to a type no
/// comparison family covers gives no type.
fn cast_target_type(to_type: &str) -> OperandType {
    let base = to_type
        .split('(')
        .next()
        .map(str::trim)
        .unwrap_or(to_type)
        .to_ascii_uppercase();
    if base == "BYTEA" {
        return BYTEA;
    }
    if base == "INTERVAL" {
        return INTERVAL;
    }
    if base == "BPCHAR" {
        return TEXT;
    }
    if base.ends_with("[]") || base == "ARRAY" {
        return ARRAY;
    }
    match CastType::from_type_name(to_type) {
        Some(CastType::Int) => integer(IntWidth::Int8),
        Some(CastType::Int4) => integer(IntWidth::Int4),
        Some(CastType::Int2) => integer(IntWidth::Int2),
        Some(CastType::Float) => FLOAT8,
        Some(CastType::Decimal(_)) => NUMERIC,
        Some(CastType::String) => TEXT,
        Some(CastType::Bool) => BOOLEAN,
        Some(CastType::Uuid) => UUID,
        Some(CastType::Timestamp) => TIMESTAMP,
        Some(CastType::Timestamptz) => TIMESTAMPTZ,
        Some(CastType::Duration) => INTERVAL,
        Some(CastType::Json | CastType::Jsonb | CastType::Date) | None => OperandType::Unknown,
    }
}

/// The type of a binary operation. A comparison or a logical operator is
/// boolean. Arithmetic over two numbers is a number. `||` over two text
/// operands is text. Any other operation carries no type.
fn binary_type(
    whole: &SqlExpr,
    left: &SqlExpr,
    op: BinaryOp,
    right: &SqlExpr,
    scope: &ColumnScope<'_>,
) -> OperandType {
    match op {
        BinaryOp::Eq
        | BinaryOp::Ne
        | BinaryOp::Gt
        | BinaryOp::Ge
        | BinaryOp::Lt
        | BinaryOp::Le
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom => BOOLEAN,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
            if let Some(width) = int_width_of(whole, scope) {
                return integer(width);
            }
            let lt = operand_type(left, scope);
            let rt = operand_type(right, scope);
            if matches!(op, BinaryOp::Add | BinaryOp::Sub) {
                let is_offset = |t: OperandType| {
                    matches!(
                        t,
                        OperandType::Typed(p)
                            if p.class == CompareClass::Interval
                                || matches!(p.name, "smallint" | "integer" | "bigint")
                    )
                };
                match (lt, rt) {
                    (OperandType::Typed(p), r)
                        if p.class == CompareClass::Instant && is_offset(r) =>
                    {
                        return OperandType::Typed(p);
                    }
                    (l, OperandType::Typed(p))
                        if matches!(op, BinaryOp::Add)
                            && p.class == CompareClass::Instant
                            && is_offset(l) =>
                    {
                        return OperandType::Typed(p);
                    }
                    (OperandType::Typed(a), OperandType::Typed(b))
                        if matches!(op, BinaryOp::Sub)
                            && a.class == CompareClass::Instant
                            && b.class == CompareClass::Instant =>
                    {
                        return INTERVAL;
                    }
                    (OperandType::Typed(a), OperandType::Typed(b))
                        if a.class == CompareClass::Interval
                            && b.class == CompareClass::Interval =>
                    {
                        return INTERVAL;
                    }
                    _ => {}
                }
            }
            if matches!(op, BinaryOp::Mul | BinaryOp::Div) {
                match (lt, op, rt) {
                    (OperandType::Typed(a), _, OperandType::Typed(b))
                        if a.class == CompareClass::Interval
                            && b.class == CompareClass::Numeric =>
                    {
                        return INTERVAL;
                    }
                    (OperandType::Typed(a), BinaryOp::Mul, OperandType::Typed(b))
                        if a.class == CompareClass::Numeric
                            && b.class == CompareClass::Interval =>
                    {
                        return INTERVAL;
                    }
                    _ => {}
                }
            }
            let (Some(a), Some(b)) = (numeric_of(lt), numeric_of(rt)) else {
                // `%` is strictly numeric (never overloaded for instants or
                // intervals). Infer a numeric result when one side is known
                // numeric and the other is `Unknown` (e.g. schemaless field).
                if op == BinaryOp::Mod {
                    match (lt, rt) {
                        (OperandType::Typed(n), OperandType::Unknown)
                        | (OperandType::Unknown, OperandType::Typed(n))
                            if n.class == CompareClass::Numeric =>
                        {
                            return if is_float(n) { FLOAT8 } else { NUMERIC };
                        }
                        _ => {}
                    }
                }
                return OperandType::Unknown;
            };
            if is_float(a) || is_float(b) {
                FLOAT8
            } else {
                NUMERIC
            }
        }
        BinaryOp::Concat => {
            let lt = operand_type(left, scope);
            let rt = operand_type(right, scope);
            if is_bytes_concat(lt, rt) {
                BYTEA
            } else if is_text_like(lt) && is_text_like(rt) {
                TEXT
            } else {
                OperandType::Unknown
            }
        }
    }
}

/// The numeric type `t` holds, when it is one.
fn numeric_of(t: OperandType) -> Option<PgType> {
    match t {
        OperandType::Typed(p) if p.class == CompareClass::Numeric => Some(p),
        OperandType::Typed(_) | OperandType::Untyped | OperandType::Unknown => None,
    }
}

/// Whether `t` is text or an untyped literal, which `||` reads as text.
fn is_text_like(t: OperandType) -> bool {
    match t {
        OperandType::Typed(p) => p.class == CompareClass::Text,
        OperandType::Untyped => true,
        OperandType::Unknown => false,
    }
}

/// Whether `lt || rt` is PostgreSQL's `bytea || bytea` operator: two bytea
/// operands, or a bytea operand paired with an untyped literal.
fn is_bytes_concat(lt: OperandType, rt: OperandType) -> bool {
    match (lt, rt) {
        (OperandType::Typed(a), OperandType::Typed(b)) => {
            a.class == CompareClass::Bytes && b.class == CompareClass::Bytes
        }
        (OperandType::Typed(a), OperandType::Untyped)
        | (OperandType::Untyped, OperandType::Typed(a)) => a.class == CompareClass::Bytes,
        _ => false,
    }
}

fn is_float(t: PgType) -> bool {
    matches!(t.cast, Some(CastType::Float))
}

/// Widen two types in the same comparison family to their common wider type.
///
/// Returns `None` when the two types belong to different families.
pub(super) fn widen_pg_type(a: PgType, b: PgType) -> Option<PgType> {
    if a.class != b.class {
        return None;
    }
    if a == b {
        return Some(a);
    }
    match a.class {
        CompareClass::Numeric => {
            let rank = |t: PgType| match t.name {
                "smallint" => 0u8,
                "integer" => 1,
                "bigint" => 2,
                "numeric" => 3,
                "real" => 4,
                "double precision" => 5,
                _ => 5,
            };
            let (ra, rb) = (rank(a), rank(b));
            // Mixing `real` with `numeric` or `bigint` widens to `double precision`.
            if (a.name == "real" && (b.name == "numeric" || b.name == "bigint"))
                || (b.name == "real" && (a.name == "numeric" || a.name == "bigint"))
            {
                return Some(PG_FLOAT8);
            }
            Some(if ra >= rb { a } else { b })
        }
        CompareClass::Instant => Some(PG_TIMESTAMPTZ),
        _ => Some(a),
    }
}

/// The type of a CASE: the widened type shared by every non-NULL branch.
/// Branches of different families, or any branch with no type, give no type.
fn case_type<'a>(
    mut branches: impl Iterator<Item = &'a SqlExpr>,
    scope: &ColumnScope<'_>,
) -> OperandType {
    let mut shared: Option<PgType> = None;
    let all_typed = branches.all(|branch| {
        if matches!(branch, SqlExpr::Literal(SqlValue::Null)) {
            return true;
        }
        match operand_type(branch, scope) {
            OperandType::Typed(t) => match shared {
                Some(acc) => match widen_pg_type(acc, t) {
                    Some(widened) => {
                        shared = Some(widened);
                        true
                    }
                    None => false,
                },
                None => {
                    shared = Some(t);
                    true
                }
            },
            OperandType::Untyped | OperandType::Unknown => false,
        }
    });
    match shared {
        Some(t) if all_typed => OperandType::Typed(t),
        Some(_) | None => OperandType::Unknown,
    }
}

#[cfg(test)]
#[path = "operand_type_tests.rs"]
mod tests;
