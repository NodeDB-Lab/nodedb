// SPDX-License-Identifier: BUSL-1.1

//! Conservative result-type inference for the planner-authoritative
//! [`OutputSchema`](crate::control::server::response_shape::schema::OutputSchema).
//!
//! Bare columns already carry their real catalog type. This module types the
//! three remaining kinds of output column — computed SELECT expressions,
//! GROUP BY keys, and aggregate results — so the pgwire shaper can advertise a
//! correct RowDescription type OID (typed text-format encoding is already in
//! place).
//!
//! Correctness rule: a WRONG non-TEXT OID makes clients fail to parse the
//! text value as that type, whereas `Text` is always safe. Every function here
//! therefore returns `DdlColType::Text` for any case it cannot type with
//! certainty — under-typing is preferred over mis-typing.

use std::collections::HashMap;

use nodedb_sql::types::query::AggregateExpr;
use nodedb_sql::types_expr::{BinaryOp, SqlExpr, SqlValue, UnaryOp};

use crate::control::server::response_shape::types::DdlColType;

/// Column type map with qualifier fallback policy.
///
/// A single-collection map holds bare column names only, so a qualified
/// reference (`t.col`) falls back to the bare name. A join (or join-backed
/// tail) map holds qualified keys alongside unambiguous bare names, so a
/// missing qualified key means an undeclared column on that side and must
/// not borrow another side's bare-name type.
#[derive(Clone, Copy)]
pub struct ColumnTypes<'a> {
    map: &'a HashMap<String, DdlColType>,
    strict_qualified: bool,
}

impl<'a> ColumnTypes<'a> {
    /// Wrap a single-collection type map where qualified references fall back
    /// to bare column names.
    pub fn single(map: &'a HashMap<String, DdlColType>) -> Self {
        Self {
            map,
            strict_qualified: false,
        }
    }

    /// Wrap a multi-side join type map where a missing qualified key never
    /// falls back to a bare column name.
    pub fn join(map: &'a HashMap<String, DdlColType>) -> Self {
        Self {
            map,
            strict_qualified: true,
        }
    }

    /// Wrap `map` with explicit qualified-lookup strictness.
    pub fn new(map: &'a HashMap<String, DdlColType>, strict_qualified: bool) -> Self {
        Self {
            map,
            strict_qualified,
        }
    }

    /// Resolve a table-qualified column reference (`table.name`).
    pub fn resolve_qualified(self, table: &str, name: &str) -> Option<DdlColType> {
        self.map
            .get(&format!("{table}.{name}"))
            .or_else(|| {
                (!self.strict_qualified)
                    .then(|| self.map.get(name))
                    .flatten()
            })
            .copied()
    }

    /// Resolve a potentially qualified column name (`t.col` or `col`).
    pub fn resolve_name(self, qname: &str) -> Option<DdlColType> {
        match qname.rsplit_once('.') {
            Some((table, name)) => self.resolve_qualified(table, name),
            None => self.map.get(qname).copied(),
        }
    }
}

/// Resolves a column reference to its catalog type from `types`. Returns
/// `None` for any non-column expression, or for a column absent from the map.
fn bare_column_type(expr: &SqlExpr, types: ColumnTypes<'_>) -> Option<DdlColType> {
    match expr {
        SqlExpr::Column {
            table: Some(table),
            name,
        } => types.resolve_qualified(table, name),
        SqlExpr::Column { table: None, name } => types.resolve_name(name),
        _ => None,
    }
}

/// Infers the result type of a computed SELECT expression under `types`.
///
/// - A bare column reference resolves to its catalog type (default `Text`).
/// - Comparison / logical / null / membership predicates are `Bool`.
/// - An integer literal is `Int4` when `i32` holds it, else `Int8`, as
///   PostgreSQL types it. Other numeric literals type as their literal
///   kind; a boolean literal is `Bool`.
/// - Arithmetic, math functions and casts take the type the evaluator gives
///   their result. The resolver casts an integer operation whose
///   PostgreSQL result is `smallint` or `integer` to that type, so the cast
///   carries its width.
/// - Everything else — string functions, arbitrary functions — defaults to
///   `Text`, the safe fallback.
pub fn infer_computed_expr_type(expr: &SqlExpr, types: &HashMap<String, DdlColType>) -> DdlColType {
    infer_computed_expr_type_scoped(expr, ColumnTypes::single(types))
}

/// Like [`infer_computed_expr_type`], honoring [`ColumnTypes`] qualifier
/// fallback policy for join vs single-collection maps.
pub fn infer_computed_expr_type_scoped(expr: &SqlExpr, types: ColumnTypes<'_>) -> DdlColType {
    match expr {
        SqlExpr::Column { .. } => bare_column_type(expr, types).unwrap_or(DdlColType::Text),
        SqlExpr::Literal(v) => match v {
            SqlValue::Int(i) => int_width_type(nodedb_query::cast::IntWidth::of_literal(*i)),
            SqlValue::Float(_) => DdlColType::Float8,
            SqlValue::Bool(_) => DdlColType::Bool,
            SqlValue::Timestamp(_) => DdlColType::Timestamp,
            SqlValue::Timestamptz(_) => DdlColType::Timestamptz,
            SqlValue::Decimal(_) => DdlColType::Numeric,
            // String / Null / Bytes / Array: no certain non-TEXT wire type —
            // stay Text.
            _ => DdlColType::Text,
        },
        SqlExpr::BinaryOp { left, op, right } => match op {
            // Comparison and logical operators yield a boolean.
            BinaryOp::Eq
            | BinaryOp::Ne
            | BinaryOp::Gt
            | BinaryOp::Ge
            | BinaryOp::Lt
            | BinaryOp::Le
            | BinaryOp::And
            | BinaryOp::Or
            | BinaryOp::IsDistinctFrom
            | BinaryOp::IsNotDistinctFrom => DdlColType::Bool,
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
                let lt = infer_computed_expr_type_scoped(left, types);
                let rt = infer_computed_expr_type_scoped(right, types);
                if matches!(op, BinaryOp::Add | BinaryOp::Sub)
                    && let Some(ty) = instant_arithmetic_type(*op, lt, rt, left, right)
                {
                    ty
                } else {
                    arithmetic_type(lt, rt)
                }
            }
            // `||` is string concatenation.
            BinaryOp::Concat => DdlColType::Text,
        },
        SqlExpr::UnaryOp { op, expr } => match op {
            UnaryOp::Not => DdlColType::Bool,
            // `-x` keeps an integer, float or numeric operand's class.
            UnaryOp::Neg => match numeric_class(infer_computed_expr_type_scoped(expr, types)) {
                Some(NumericClass::Integer) => DdlColType::Int8,
                Some(NumericClass::Float) => DdlColType::Float8,
                Some(NumericClass::Numeric) => DdlColType::Numeric,
                None => DdlColType::Text,
            },
        },
        SqlExpr::IsNull { .. }
        | SqlExpr::InList { .. }
        | SqlExpr::QuantifiedCompare { .. }
        | SqlExpr::Between { .. }
        | SqlExpr::Like { .. } => DdlColType::Bool,
        // `time_bucket` keeps the type of the column it buckets.
        SqlExpr::Function { name, args, .. } if name.eq_ignore_ascii_case("time_bucket") => {
            let mut columns = args.iter().filter(|a| matches!(a, SqlExpr::Column { .. }));
            match (columns.next(), columns.next()) {
                (Some(column), None) => time_bucket_type(bare_column_type(column, types)),
                _ => DdlColType::Text,
            }
        }
        // A CASE yields one of its branches. When every non-NULL branch has
        // one type, that is the CASE's type.
        SqlExpr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let mut branch_types = when_then
                .iter()
                .map(|(_, then)| then)
                .chain(else_expr.as_deref())
                .filter(|branch| !matches!(branch, SqlExpr::Literal(SqlValue::Null)))
                .map(|branch| infer_computed_expr_type_scoped(branch, types));
            match branch_types.next() {
                Some(first) if branch_types.all(|ty| ty == first) => first,
                Some(_) | None => DdlColType::Text,
            }
        }
        // A cast yields its target type, or NULL.
        SqlExpr::Cast { to_type, .. } => cast_type(to_type),
        // A math function is typed as the evaluator types its result. String
        // functions and any other call are not certainly non-TEXT.
        SqlExpr::Function { name, args, .. } => {
            math_function_type(name, args, types).unwrap_or(DdlColType::Text)
        }
        // Subqueries, wildcards and array literals stay Text.
        SqlExpr::Subquery(_) | SqlExpr::Wildcard | SqlExpr::ArrayLiteral(_) => DdlColType::Text,
    }
}

/// Whether a numeric wire type holds integer, float or numeric cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumericClass {
    Integer,
    Float,
    Numeric,
}

/// The class of a numeric wire type. `None` for every other type.
fn numeric_class(ty: DdlColType) -> Option<NumericClass> {
    match ty {
        DdlColType::Int8 | DdlColType::Int4 | DdlColType::Int2 => Some(NumericClass::Integer),
        DdlColType::Float8 | DdlColType::Float4 => Some(NumericClass::Float),
        DdlColType::Numeric => Some(NumericClass::Numeric),
        DdlColType::Text
        | DdlColType::Varchar
        | DdlColType::Bool
        | DdlColType::Bytea
        | DdlColType::Json
        | DdlColType::Jsonb
        | DdlColType::Timestamp
        | DdlColType::Timestamptz
        | DdlColType::Uuid
        | DdlColType::Float4Array
        | DdlColType::Float8Array => None,
    }
}

/// The type of `left op right` for an arithmetic operator.
///
/// - A float operand makes the result `Float8`, whatever the other: the
///   evaluator reads the other operand as a float, or yields NULL.
/// - Two integers are `Int8`: `/` and `%` truncate toward zero. An
///   operation the resolver typed `smallint` or `integer` reaches here as a
///   cast to that type, so an uncast one is evaluated as `bigint`.
/// - A numeric with an integer or a numeric is `Numeric`.
/// - Any other pair is `Text`.
fn is_instant_col_type(ty: DdlColType) -> bool {
    matches!(ty, DdlColType::Timestamp | DdlColType::Timestamptz)
}

fn is_duration_expr(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Literal(SqlValue::Duration(_)) => true,
        SqlExpr::Cast { to_type, .. } => {
            matches!(
                nodedb_query::CastType::from_type_name(to_type),
                Some(nodedb_query::CastType::Duration)
            ) || to_type.eq_ignore_ascii_case("INTERVAL")
        }
        _ => false,
    }
}

fn instant_arithmetic_type(
    op: BinaryOp,
    left: DdlColType,
    right: DdlColType,
    left_expr: &SqlExpr,
    right_expr: &SqlExpr,
) -> Option<DdlColType> {
    let is_offset = |ty: DdlColType, expr: &SqlExpr| {
        matches!(numeric_class(ty), Some(NumericClass::Integer)) || is_duration_expr(expr)
    };
    if is_instant_col_type(left) && is_offset(right, right_expr) {
        return Some(left);
    }
    if matches!(op, BinaryOp::Add) && is_instant_col_type(right) && is_offset(left, left_expr) {
        return Some(right);
    }
    None
}

fn arithmetic_type(left: DdlColType, right: DdlColType) -> DdlColType {
    match (numeric_class(left), numeric_class(right)) {
        (Some(NumericClass::Float), _) | (_, Some(NumericClass::Float)) => DdlColType::Float8,
        (Some(NumericClass::Integer), Some(NumericClass::Integer)) => DdlColType::Int8,
        (Some(_), Some(_)) => DdlColType::Numeric,
        _ => DdlColType::Text,
    }
}

/// The type of a math function call, as the evaluator types its result.
/// `None` for a name that is not a math function.
///
/// - `abs` keeps its argument's type.
/// - `ceil`, `floor` and `sign` are `Numeric` over a numeric, else `Float8`.
/// - `round` is `Numeric` over a numeric, and over an integer with places;
///   `Float8` over a float or a lone integer.
/// - `mod` is the `%` operator.
/// - `power`, `sqrt`, `exp` and the logarithms are `Numeric` when an
///   argument is numeric and none is a float, else `Float8`. `log(b, x)` is
///   `Numeric` over integers too. An untyped argument is `Text`.
fn math_function_type(name: &str, args: &[SqlExpr], types: ColumnTypes<'_>) -> Option<DdlColType> {
    let arg = |i: usize| {
        args.get(i).map_or(DdlColType::Text, |a| {
            infer_computed_expr_type_scoped(a, types)
        })
    };
    let first = || numeric_class(arg(0));
    let exact_or_float = || match first() {
        Some(NumericClass::Numeric) => DdlColType::Numeric,
        Some(_) => DdlColType::Float8,
        None => DdlColType::Text,
    };
    Some(match name.to_ascii_lowercase().as_str() {
        "abs" => match first() {
            Some(NumericClass::Integer) => DdlColType::Int8,
            Some(NumericClass::Float) => DdlColType::Float8,
            Some(NumericClass::Numeric) => DdlColType::Numeric,
            None => DdlColType::Text,
        },
        "ceil" | "ceiling" | "floor" | "sign" => exact_or_float(),
        "now" | "current_timestamp" => DdlColType::Timestamptz,
        "coalesce" => {
            let mut arg_types = args
                .iter()
                .filter(|a| !matches!(a, SqlExpr::Literal(SqlValue::Null)))
                .map(|a| infer_computed_expr_type_scoped(a, types));
            let Some(mut acc) = arg_types.next() else {
                return Some(DdlColType::Text);
            };
            for ty in arg_types {
                if ty == acc {
                    continue;
                }
                match (numeric_class(acc), numeric_class(ty)) {
                    (Some(NumericClass::Integer), Some(NumericClass::Integer)) => {
                        let rank = |c: DdlColType| match c {
                            DdlColType::Int8 => 3,
                            DdlColType::Int4 => 2,
                            DdlColType::Int2 => 1,
                            _ => 0,
                        };
                        acc = if rank(ty) > rank(acc) { ty } else { acc };
                    }
                    (Some(NumericClass::Float), Some(_)) | (Some(_), Some(NumericClass::Float)) => {
                        acc = DdlColType::Float8;
                    }
                    (Some(NumericClass::Numeric), Some(NumericClass::Integer))
                    | (Some(NumericClass::Integer), Some(NumericClass::Numeric)) => {
                        acc = DdlColType::Numeric;
                    }
                    _ => return Some(DdlColType::Text),
                }
            }
            acc
        }
        "length" | "char_length" | "character_length" => DdlColType::Int8,
        "vector_distance"
        | "vector_cosine_distance"
        | "vector_neg_inner_product"
        | "st_distance"
        | "bm25_score"
        | "sparse_score"
        | "rrf_score" => DdlColType::Float8,
        "st_dwithin" | "st_contains" | "st_intersects" | "st_within" => DdlColType::Bool,
        "round" => match first() {
            Some(NumericClass::Integer) if args.len() >= 2 => DdlColType::Numeric,
            _ => exact_or_float(),
        },
        "mod" => arithmetic_type(arg(0), arg(1)),
        "power" | "pow" | "sqrt" | "exp" | "ln" | "log" | "log10" | "log2" => {
            let lower = name.to_ascii_lowercase();
            let two_arg_log = lower == "log" && args.len() >= 2;
            let arity = if two_arg_log || matches!(lower.as_str(), "power" | "pow") {
                2
            } else {
                1
            };
            let classes: Option<Vec<NumericClass>> =
                (0..arity).map(|i| numeric_class(arg(i))).collect();
            match classes {
                None => DdlColType::Text,
                Some(classes) if classes.contains(&NumericClass::Float) => DdlColType::Float8,
                Some(classes) if two_arg_log || classes.contains(&NumericClass::Numeric) => {
                    DdlColType::Numeric
                }
                Some(_) => DdlColType::Float8,
            }
        }
        _ => return None,
    })
}

/// The wire type of an integer of `width`.
fn int_width_type(width: nodedb_query::cast::IntWidth) -> DdlColType {
    use nodedb_query::cast::IntWidth;
    match width {
        IntWidth::Int2 => DdlColType::Int2,
        IntWidth::Int4 => DdlColType::Int4,
        IntWidth::Int8 => DdlColType::Int8,
    }
}

/// The type a `CAST` to `to_type` yields. A name no runtime cast covers is
/// `Text`.
pub fn cast_type(to_type: &str) -> DdlColType {
    use nodedb_query::CastType;
    match CastType::from_type_name(to_type) {
        Some(CastType::Int) => DdlColType::Int8,
        Some(CastType::Int4) => DdlColType::Int4,
        Some(CastType::Int2) => DdlColType::Int2,
        Some(CastType::Float) => DdlColType::Float8,
        Some(CastType::Bool) => DdlColType::Bool,
        Some(CastType::Decimal(_)) => DdlColType::Numeric,
        Some(CastType::Uuid) => DdlColType::Uuid,
        Some(CastType::Timestamp) => DdlColType::Timestamp,
        Some(CastType::Timestamptz) => DdlColType::Timestamptz,
        Some(CastType::String | CastType::Duration) | None => DdlColType::Text,
    }
}

/// The result type of a `time_bucket` call over a column of type `source`.
///
/// A bucket of an instant is an instant of the same kind, and a bucket of a
/// `BIGINT` is a `BIGINT`. Any other source, or none, is `Text`.
pub fn time_bucket_type(source: Option<DdlColType>) -> DdlColType {
    match source {
        Some(ty @ (DdlColType::Timestamp | DdlColType::Timestamptz | DdlColType::Int8)) => ty,
        Some(_) | None => DdlColType::Text,
    }
}

/// Infers the result type of an aggregate expression.
///
/// - `COUNT(...)` is always Postgres `bigint` (`Int8`).
/// - `MIN`/`MAX` keep their argument's inferred type: a bare column's
///   declared type, or the type of a literal or expression, as in `max(5)`.
///   An unresolvable argument is `Text`.
/// - `SUM` is typed from its argument's inferred type, as PostgreSQL types
///   it: `Int8` over a `smallint` or `integer`, `Numeric` over a `bigint` or
///   a numeric, `Float8` over a float. The run-time SUM of integers is an
///   integer while the total fits `i64`, else a numeric, and both render as
///   valid `numeric` text. An untyped argument is `Text`.
/// - `AVG` is typed from its argument's inferred type, as PostgreSQL types
///   it: `Float8` over a float argument, `Numeric` over an integer or a
///   numeric one. An untyped argument can hold either kind, so its AVG is a
///   float or a numeric by the data: `Text`.
/// - Any other aggregate, or an unresolvable argument, is `Text`.
pub fn infer_aggregate_type(
    agg: &AggregateExpr,
    types: &HashMap<String, DdlColType>,
) -> DdlColType {
    match agg.function.as_str() {
        // A HyperLogLog estimate finalizes to a rounded integer.
        "count" | "approx_count_distinct" => DdlColType::Int8,
        // A t-digest quantile, an interpolated percentile, and every
        // Welford dispersion finalize to a float, or NULL.
        "approx_percentile" | "percentile_cont" | "stddev" | "stddev_pop" | "stddev_samp"
        | "variance" | "var_pop" | "var_samp" | "ts_stddev" => DdlColType::Float8,
        // The space-saving top-k finalizes to an array of
        // `{item, count, error}` objects.
        "approx_topk" => DdlColType::Json,
        "min" | "max" => agg
            .args
            .first()
            .map_or(DdlColType::Text, |arg| infer_computed_expr_type(arg, types)),
        "sum" => match agg
            .args
            .first()
            .map(|arg| infer_computed_expr_type(arg, types))
        {
            Some(DdlColType::Int2 | DdlColType::Int4) => DdlColType::Int8,
            Some(DdlColType::Int8 | DdlColType::Numeric) => DdlColType::Numeric,
            Some(DdlColType::Float8 | DdlColType::Float4) => DdlColType::Float8,
            _ => DdlColType::Text,
        },
        // PostgreSQL's `avg` is float8 over a float and numeric over an
        // integer or a numeric. The run-time AVG is a float when a float
        // cell is fed, else a numeric. `avg_distinct` is the same.
        "avg" | "avg_distinct" => match agg
            .args
            .first()
            .and_then(|arg| numeric_class(infer_computed_expr_type(arg, types)))
        {
            Some(NumericClass::Float) => DdlColType::Float8,
            Some(NumericClass::Integer | NumericClass::Numeric) => DdlColType::Numeric,
            None => DdlColType::Text,
        },
        _ => DdlColType::Text,
    }
}

#[cfg(test)]
#[path = "output_schema_types_tests.rs"]
mod tests;
