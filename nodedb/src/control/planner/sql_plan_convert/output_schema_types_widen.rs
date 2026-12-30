// SPDX-License-Identifier: BUSL-1.1

//! Conservative result-type inference for conditional expressions (`CASE`,
//! `coalesce`, `greatest`, `least`, `nullif`) in [`super::output_schema_types`].

use nodedb_sql::types_expr::{SqlExpr, SqlValue};

use crate::control::server::response_shape::types::DdlColType;

use super::output_schema_types::{ColumnTypes, infer_computed_expr_type_scoped};

/// Infers the wire type of `coalesce`, `greatest`, `least`, and `nullif`.
/// Returns `None` for any other function name.
pub(super) fn conditional_function_type(
    name: &str,
    args: &[SqlExpr],
    types: ColumnTypes<'_>,
) -> Option<DdlColType> {
    if name.eq_ignore_ascii_case("coalesce")
        || name.eq_ignore_ascii_case("greatest")
        || name.eq_ignore_ascii_case("least")
    {
        return Some(common_expr_type(args.iter(), types));
    }
    if name.eq_ignore_ascii_case("pg_date_diff") {
        return Some(DdlColType::Int4);
    }
    if name.eq_ignore_ascii_case("pg_json_concat") {
        return Some(DdlColType::Jsonb);
    }
    if name.eq_ignore_ascii_case("nullif") {
        return Some(match args.first() {
            Some(SqlExpr::Literal(SqlValue::Null)) | None => DdlColType::Text,
            Some(first) => infer_computed_expr_type_scoped(first, types),
        });
    }
    None
}

/// The widened wire type shared by every non-NULL expression in `exprs`, or
/// `DdlColType::Text` when none is known or any pair cannot widen safely.
pub(super) fn common_expr_type<'a>(
    exprs: impl Iterator<Item = &'a SqlExpr>,
    types: ColumnTypes<'_>,
) -> DdlColType {
    let mut shared: Option<DdlColType> = None;
    for expr in exprs.filter(|e| !matches!(e, SqlExpr::Literal(SqlValue::Null))) {
        let ty = infer_computed_expr_type_scoped(expr, types);
        shared = match shared {
            None => Some(ty),
            Some(acc) => match widen_ddl_type(acc, ty) {
                Some(w) => Some(w),
                None => return DdlColType::Text,
            },
        };
    }
    shared.unwrap_or(DdlColType::Text)
}

/// Safely widen two wire types when pgwire text and binary encoders accept
/// both runtime cell representations under the widened type.
pub(super) fn widen_ddl_type(a: DdlColType, b: DdlColType) -> Option<DdlColType> {
    use DdlColType::{Float4, Float8, Int2, Int4, Int8, Numeric, Timestamp, Timestamptz};
    if a == b {
        return Some(a);
    }
    let (lo, hi) = match (a, b) {
        (Int2, Int4) | (Int4, Int2) => return Some(Int4),
        (Int2 | Int4, Int8) | (Int8, Int2 | Int4) => return Some(Int8),
        (Int2 | Int4 | Int8, Numeric) | (Numeric, Int2 | Int4 | Int8) => return Some(Numeric),
        (Timestamp, Timestamptz) | (Timestamptz, Timestamp) => return Some(Timestamptz),
        pair => pair,
    };
    // A float beside any other number makes a float, as in PostgreSQL.
    let is_number = |t| matches!(t, Int2 | Int4 | Int8 | Numeric | Float4 | Float8);
    let is_float = |t| matches!(t, Float4 | Float8);
    (is_number(lo) && is_number(hi) && (is_float(lo) || is_float(hi))).then_some(Float8)
}
