// SPDX-License-Identifier: Apache-2.0

//! Lower array-element `||` concatenation to `array_append` / `array_prepend`
//! when plan-time types distinguish an array operand from a typed scalar
//! operand (including a declared scalar column or typed NULL cast).
//!
//! Runtime `BinaryOp::Concat` cannot tell whether a `Value::Null` came from a
//! typed scalar (`NULL::int` / `n INT`) or an untyped `NULL` / `NULL::int[]`.
//! Lowering typed array-scalar pairs at plan time preserves PostgreSQL's rule:
//! `ARRAY[1] || NULL::int` and `ARRAY[1] || n` (when `n` is `INT` holding
//! `NULL`) append `NULL` (`{1,NULL}`), while `ARRAY[1] || NULL` and
//! `ARRAY[1] || NULL::int[]` concatenate arrays (`{1}`).

use crate::planner::compare_type::{CompareClass, OperandType, is_json_column, operand_type};
use crate::resolver::ColumnScope;
use crate::types::{BinaryOp, SqlDataType, SqlExpr, SqlValue};

/// The expression `left || right` plans to: `array_append(left, right)` or
/// `array_prepend(left, right)` when it pairs a known array operand with a
/// known scalar operand, `pg_json_concat(left, right)` for a `jsonb` operand
/// beside another one or an untyped literal, else the `||` operator itself.
pub(super) fn lower_concat(left: SqlExpr, right: SqlExpr, scope: &ColumnScope<'_>) -> SqlExpr {
    let left_arr = is_array_expr(&left, scope);
    let right_arr = is_array_expr(&right, scope);
    if left_arr && !right_arr && is_typed_scalar_expr(&right, scope) {
        return SqlExpr::Function {
            name: "array_append".into(),
            args: vec![left, right],
            distinct: false,
        };
    }
    if right_arr && !left_arr && is_typed_scalar_expr(&left, scope) {
        return SqlExpr::Function {
            name: "array_prepend".into(),
            args: vec![left, right],
            distinct: false,
        };
    }
    if !left_arr && !right_arr {
        let (left_json, right_json) = (is_json(&left, scope), is_json(&right, scope));
        if (left_json || right_json)
            && (left_json || is_text_literal(&left))
            && (right_json || is_text_literal(&right))
        {
            return SqlExpr::Function {
                name: "pg_json_concat".into(),
                args: vec![as_document(left), as_document(right)],
                distinct: false,
            };
        }
    }
    SqlExpr::BinaryOp {
        left: Box::new(left),
        op: BinaryOp::Concat,
        right: Box::new(right),
    }
}

/// Whether `expr` is a `jsonb` value. `||` joins two of them as documents.
fn is_json(expr: &SqlExpr, scope: &ColumnScope<'_>) -> bool {
    match expr {
        SqlExpr::Cast { to_type, .. } => to_type.trim().eq_ignore_ascii_case("jsonb"),
        SqlExpr::Function { name, .. }
            if matches!(name.as_str(), "pg_json_get" | "pg_json_path_get") =>
        {
            true
        }
        SqlExpr::Column { table, name } => scope
            .declared_column(table.as_deref(), name)
            .is_some_and(is_json_column),
        _ => matches!(
            operand_type(expr, scope),
            OperandType::Typed(pg) if pg.class == CompareClass::Json
        ),
    }
}

fn is_text_literal(expr: &SqlExpr) -> bool {
    matches!(expr, SqlExpr::Literal(SqlValue::String(_)))
}

/// `expr`, with an untyped literal read as `jsonb`.
fn as_document(expr: SqlExpr) -> SqlExpr {
    if is_text_literal(&expr) {
        SqlExpr::Cast {
            expr: Box::new(expr),
            to_type: "JSONB".into(),
        }
    } else {
        expr
    }
}

fn is_array_raw_type(raw: &str) -> bool {
    let trimmed = raw.trim();
    trimmed.ends_with("[]") || trimmed.eq_ignore_ascii_case("ARRAY")
}

fn is_array_expr(expr: &SqlExpr, scope: &ColumnScope<'_>) -> bool {
    match expr {
        SqlExpr::ArrayLiteral(_) | SqlExpr::Literal(SqlValue::Array(_)) => true,
        SqlExpr::Cast { to_type, .. } => is_array_raw_type(to_type),
        SqlExpr::Column { table, name } => scope
            .declared_column(table.as_deref(), name)
            .and_then(|c| c.raw_type.as_deref())
            .is_some_and(is_array_raw_type),
        SqlExpr::Function { name, .. } => matches!(
            name.to_ascii_lowercase().as_str(),
            "make_array"
                | "array_append"
                | "array_prepend"
                | "array_concat"
                | "array_cat"
                | "array_remove"
                | "array_distinct"
                | "array_reverse"
                | "string_to_array"
        ),
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Concat,
            right,
        } => is_array_expr(left, scope) || is_array_expr(right, scope),
        _ => false,
    }
}

fn is_typed_scalar_expr(expr: &SqlExpr, scope: &ColumnScope<'_>) -> bool {
    if is_array_expr(expr, scope) {
        return false;
    }
    match operand_type(expr, scope) {
        OperandType::Typed(pg) => pg.class != CompareClass::Array,
        OperandType::Unknown => {
            if let SqlExpr::Column { table, name } = expr
                && let Some(col) = scope.declared_column(table.as_deref(), name)
            {
                return col.data_type == SqlDataType::String;
            }
            false
        }
        OperandType::Untyped => false,
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::DatabaseId;

    use crate::types::{
        CollectionInfo, ColumnInfo, EngineType, SqlCatalog, SqlCatalogError, SqlDataType, SqlExpr,
        SqlPlan,
    };

    struct ConcatCatalog;

    fn col(name: &str, data_type: SqlDataType, raw_type: Option<&str>, pk: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.into(),
            data_type,
            nullable: !pk,
            is_primary_key: pk,
            default: None,
            raw_type: raw_type.map(str::to_string),
            int_width: None,
            float_width: None,
        }
    }

    impl SqlCatalog for ConcatCatalog {
        fn get_collection(
            &self,
            _database_id: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            if name != "t" {
                return Ok(None);
            }
            Ok(Some(CollectionInfo {
                name: "t".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col("id", SqlDataType::String, None, true),
                    col("n", SqlDataType::Int64, Some("INT"), false),
                    col("s", SqlDataType::String, Some("TEXT"), false),
                    col("arr", SqlDataType::Json, Some("INT[]"), false),
                ],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: false,
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    fn first_projection_expr(sql: &str) -> SqlExpr {
        let plans = crate::plan_sql(sql, &ConcatCatalog).expect("plan succeeds");
        let projection = match &plans[0] {
            SqlPlan::Scan { projection, .. } => projection,
            SqlPlan::Subquery { projection, .. } => projection,
            other => panic!("unexpected plan: {other:?}"),
        };
        match &projection[0] {
            crate::types::Projection::Computed { expr, .. }
            | crate::types::Projection::CpComputed { expr, .. } => expr.clone(),
            other => panic!("expected computed projection, got {other:?}"),
        }
    }

    #[test]
    fn array_concat_with_declared_scalar_column_lowers_to_append_and_prepend() {
        let append = first_projection_expr("SELECT ARRAY[1] || n FROM t");
        assert!(
            matches!(&append, SqlExpr::Function { name, args, .. } if name == "array_append" && args.len() == 2),
            "expected array_append, got {append:?}"
        );

        let prepend = first_projection_expr("SELECT n || ARRAY[1] FROM t");
        assert!(
            matches!(&prepend, SqlExpr::Function { name, args, .. } if name == "array_prepend" && args.len() == 2),
            "expected array_prepend, got {prepend:?}"
        );

        let text_pk = first_projection_expr("SELECT ARRAY['a'] || id FROM t");
        assert!(
            matches!(&text_pk, SqlExpr::Function { name, .. } if name == "array_append"),
            "expected array_append for text PK, got {text_pk:?}"
        );

        let typed_null = first_projection_expr("SELECT ARRAY[1] || NULL::int FROM t");
        assert!(
            matches!(&typed_null, SqlExpr::Function { name, .. } if name == "array_append"),
            "expected array_append for NULL::int, got {typed_null:?}"
        );

        let arr_col_scalar = first_projection_expr("SELECT arr || n FROM t");
        assert!(
            matches!(&arr_col_scalar, SqlExpr::Function { name, .. } if name == "array_append"),
            "expected array_append for INT[] || INT, got {arr_col_scalar:?}"
        );
    }

    #[test]
    fn array_concat_with_untyped_null_or_array_stays_concat() {
        for sql in [
            "SELECT ARRAY[1] || NULL FROM t",
            "SELECT ARRAY[1] || NULL::int[] FROM t",
            "SELECT ARRAY[1] || arr FROM t",
            "SELECT ARRAY[1] || ARRAY[2] FROM t",
            "SELECT s || NULL FROM t",
        ] {
            let expr = first_projection_expr(sql);
            assert!(
                matches!(
                    expr,
                    SqlExpr::BinaryOp {
                        op: crate::types::BinaryOp::Concat,
                        ..
                    }
                ),
                "`{sql}`: expected BinaryOp::Concat, got {expr:?}"
            );
        }
    }
}
