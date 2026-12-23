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
use nodedb_types::columnar::FloatWidth;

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
            .declared_column(table.as_deref(), name)
            .map_or(OperandType::Unknown, column_type),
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
            numeric @ OperandType::Typed(PgType {
                class: CompareClass::Numeric,
                ..
            }) => numeric,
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
        SqlExpr::Function { .. }
        | SqlExpr::Subquery(_)
        | SqlExpr::Wildcard
        | SqlExpr::ArrayLiteral(_) => OperandType::Unknown,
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

/// The type of a declared column.
///
/// A text primary key carries no comparison type: a row's identity is the
/// text its key renders to, so a key compares with a number by that text.
/// A JSON, vector or geometry column, and a column of no known type, carry
/// none either: the runtime comparison decides them.
pub fn column_type(column: &ColumnInfo) -> OperandType {
    if crate::planner::declared_vector_coerce::declared_vector_dim(column).is_some() {
        return OperandType::Unknown;
    }
    match column.data_type {
        SqlDataType::String if column.is_primary_key => OperandType::Unknown,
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
        SqlDataType::Vector(_)
        | SqlDataType::Geometry
        | SqlDataType::Json
        | SqlDataType::Unknown => OperandType::Unknown,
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
        None => OperandType::Unknown,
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
                    _ => {}
                }
            }
            let (Some(a), Some(b)) = (numeric_of(lt), numeric_of(rt)) else {
                return OperandType::Unknown;
            };
            if is_float(a) || is_float(b) {
                FLOAT8
            } else {
                NUMERIC
            }
        }
        BinaryOp::Concat => {
            if is_text_like(operand_type(left, scope)) && is_text_like(operand_type(right, scope)) {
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

fn is_float(t: PgType) -> bool {
    matches!(t.cast, Some(CastType::Float))
}

/// The type of a CASE: the type every non-NULL branch shares. Branches of
/// different families, or any branch with no type, give no type.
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
                Some(first) => first.class == t.class,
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
mod tests {
    use super::*;

    fn column(data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
        ColumnInfo {
            name: "c".into(),
            data_type,
            nullable: true,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn name(t: OperandType) -> &'static str {
        match t {
            OperandType::Typed(t) => t.name,
            OperandType::Untyped => "untyped",
            OperandType::Unknown => "unknown",
        }
    }

    #[test]
    fn literals_take_their_postgres_types() {
        assert_eq!(name(literal_type(&SqlValue::Int(5))), "integer");
        assert_eq!(name(literal_type(&SqlValue::Int(i64::MAX))), "bigint");
        assert_eq!(name(literal_type(&SqlValue::Bool(true))), "boolean");
        assert_eq!(
            name(literal_type(&SqlValue::Decimal(rust_decimal::Decimal::ONE))),
            "numeric"
        );
        assert_eq!(
            literal_type(&SqlValue::String("x".into())),
            OperandType::Untyped
        );
        assert_eq!(literal_type(&SqlValue::Null), OperandType::Unknown);
    }

    #[test]
    fn declared_columns_take_their_declared_types() {
        assert_eq!(
            name(column_type(&column(SqlDataType::Int64, false))),
            "bigint"
        );
        assert_eq!(
            name(column_type(&column(SqlDataType::String, false))),
            "text"
        );
        assert_eq!(
            name(column_type(&column(SqlDataType::Timestamptz, false))),
            "timestamp with time zone"
        );
        assert_eq!(
            name(column_type(&column(SqlDataType::Json, false))),
            "unknown"
        );
    }

    /// A text primary key compares by the text its key renders to.
    #[test]
    fn a_text_primary_key_carries_no_type() {
        assert_eq!(
            column_type(&column(SqlDataType::String, true)),
            OperandType::Unknown
        );
        assert_eq!(
            name(column_type(&column(SqlDataType::Int64, true))),
            "bigint"
        );
    }

    #[test]
    fn casts_take_their_target_types() {
        assert_eq!(name(cast_target_type("TEXT")), "text");
        assert_eq!(name(cast_target_type("SMALLINT")), "smallint");
        assert_eq!(name(cast_target_type("NUMERIC(5,2)")), "numeric");
        assert_eq!(name(cast_target_type("BYTEA")), "bytea");
        assert_eq!(name(cast_target_type("GEOMETRY")), "unknown");
    }

    #[test]
    fn expressions_take_the_type_their_operators_give() {
        let scope = ColumnScope::Unchecked;
        let lit = |v: SqlValue| Box::new(SqlExpr::Literal(v));
        let sum = SqlExpr::BinaryOp {
            left: lit(SqlValue::Float(1.5)),
            op: BinaryOp::Add,
            right: lit(SqlValue::Int(1)),
        };
        assert_eq!(name(operand_type(&sum, &scope)), "double precision");
        let cmp = SqlExpr::BinaryOp {
            left: lit(SqlValue::Int(1)),
            op: BinaryOp::Lt,
            right: lit(SqlValue::Int(2)),
        };
        assert_eq!(name(operand_type(&cmp, &scope)), "boolean");
        let concat = SqlExpr::BinaryOp {
            left: lit(SqlValue::String("a".into())),
            op: BinaryOp::Concat,
            right: lit(SqlValue::String("b".into())),
        };
        assert_eq!(name(operand_type(&concat, &scope)), "text");
        let column = SqlExpr::Column {
            table: None,
            name: "x".into(),
        };
        assert_eq!(operand_type(&column, &scope), OperandType::Unknown);
    }
}
