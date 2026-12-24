// SPDX-License-Identifier: Apache-2.0

//! Plan construction for the KV engine's `VALUES`-clause insert paths
//! (plain `INSERT`, `UPSERT`, and `INSERT ... ON CONFLICT DO UPDATE`).

use super::declared_defaults::materialize_cell_row;
use super::params::KvInsertParams;
use super::range_check::{
    check_declared_float_ranges, check_declared_float_ranges_in_assignments,
    check_declared_int_ranges, check_declared_int_ranges_in_assignments,
};
use super::value_convert::{ValuesCell, expr_to_values_cell_with_session};
use crate::error::{Result, SqlError};
use crate::planner::declared_type_coerce::{
    coerce_assignments_to_declared_types, coerce_row_to_declared_types,
};
use crate::planner::defaults::ColumnDefaults;
use crate::types::*;

/// Build a `SqlPlan::KvInsert` from a VALUES clause. Shared by plain INSERT,
/// UPSERT, and `INSERT ... ON CONFLICT (key) DO UPDATE` — the three paths
/// differ only in `intent` and `on_conflict_updates`, never in how entries
/// are extracted from the row exprs.
///
/// `params.pk_col` is the schema-defined primary-key column name from
/// `CollectionInfo::primary_key`.  When supplied, that column is used as
/// the KV key regardless of whether it is named `"key"`.  Falls back to
/// the literal name `"key"` when `pk_col` is `None` (legacy / generic
/// KV collections that use the built-in key/value column convention).
pub(crate) fn build_kv_insert_plan(params: KvInsertParams<'_>) -> Result<Vec<SqlPlan>> {
    let KvInsertParams {
        collection: table_name,
        columns,
        rows_ast,
        intent,
        mut on_conflict_updates,
        on_conflict_volatile,
        pk_col,
        declared_columns,
        catalog,
    } = params;
    // Positional KV insert (no column list): the key/value split below is
    // driven entirely by matching column *names* against `key_col_name`/
    // `"ttl"`. With an empty `columns` list there is no key to bind to, so
    // every row would silently become an empty-keyed, empty-valued entry
    // (all colliding). `DEFAULT VALUES` (an empty row list) still proceeds
    // so declared defaults can materialize.
    if columns.is_empty() && rows_ast.iter().any(|row| !row.is_empty()) {
        return Err(SqlError::PositionalKvInsertUnsupported {
            collection: table_name,
        });
    }
    refuse_implicit_key_column(
        &table_name,
        pk_col,
        on_conflict_updates.iter().map(|(name, _)| name.as_str()),
    )?;
    let key_col_name = pk_col.unwrap_or(IMPLICIT_KEY_COLUMN);
    // When using a named primary-key column (e.g. `k STRING PRIMARY KEY`), we
    // store the key bytes in the KV key slot AND also keep the column in the
    // value map.  This allows scan filters on the primary-key column (e.g.
    // `WHERE k = 'x'`) and projection (e.g. `SELECT k FROM ...`) to work
    // without teaching the KV scan handler to inspect the raw key bytes.
    // The only column we exclude from the value map is the built-in `"key"`
    // sentinel (used by raw key/value KV collections) and `"ttl"`.
    // Keyed by NAME rather than by position in the statement's column list:
    // a column materialized from its DEFAULT is appended to the row and has no
    // position in that list, so an index-keyed rule would silently stop
    // excluding it. The two rules must agree however the cell arrived.
    let excluded_from_value = |name: &str| {
        // Exclude the raw "key" sentinel column (not a named PK column).
        (key_col_name == "key" && name == "key") || name == "ttl"
    };
    // Resolve every row's literals once, then coerce each cell to its declared
    // column type. Unlike the strict, columnar, and timeseries engines, KV has
    // no typed write path: its engine stores the bytes it is handed and the
    // declared schema exists only here, in the catalog. Without this the
    // stored cell's type is whatever the literal happened to resolve to — a
    // fractional literal is an exact `Decimal`, which serializes as a msgpack
    // string — while `RowDescription` advertises the declared numeric type, and
    // the read path can only encode SQL NULL for it. See
    // `declared_type_coerce` for the full rationale.
    // Compiled once, outside the row loop: a DEFAULT expression's parse is a
    // property of the declaration, not of the row.
    let compiled_defaults = ColumnDefaults::compile_columns(declared_columns)?;
    let mut coerced_rows: Vec<Vec<(String, SqlValue)>> = Vec::with_capacity(rows_ast.len());
    let mut volatile_defaults = on_conflict_volatile;
    let crs = catalog.crs_context();
    let describing = catalog.is_describing();
    let session = catalog.session_context();
    for row_exprs in rows_ast {
        let mut cell_row: Vec<(String, ValuesCell)> = Vec::with_capacity(columns.len());
        for (i, col) in columns.iter().enumerate() {
            let Some(expr) = row_exprs.get(i) else { break };
            let (cell, cell_volatile) =
                expr_to_values_cell_with_session(expr, &crs, &session, describing)?;
            if cell_volatile {
                catalog.mark_session_dependent();
            }
            volatile_defaults |= cell_volatile;
            cell_row.push((col.clone(), cell));
        }
        let (mut row, row_volatile) = materialize_cell_row(&compiled_defaults, cell_row, catalog)?;
        volatile_defaults |= row_volatile;
        // Checked after DEFAULTs land, so a defaulted `key` column is refused too.
        refuse_implicit_key_column(
            &table_name,
            pk_col,
            row.iter().map(|(name, _)| name.as_str()),
        )?;
        // The key column is exempt — see `coerce_rows_to_declared_types`.
        coerce_row_to_declared_types(declared_columns, &mut row, Some(key_col_name), describing)?;
        coerced_rows.push(row);
    }
    // KV returns early from every INSERT/UPSERT entry point, so the declared
    // width check lives here rather than at the call sites — otherwise a
    // fourth KV entry point could be added without it. It runs on the coerced
    // values so a literal that only becomes an integer through coercion is
    // still range-checked against its declared width.
    check_declared_int_ranges(declared_columns, &coerced_rows)?;
    check_declared_float_ranges(declared_columns, &coerced_rows)?;
    // `ON CONFLICT DO UPDATE SET col = <constant>` writes through the same
    // untyped KV path as the inserted row, so its constants need the same
    // declared-type coercion.
    coerce_assignments_to_declared_types(
        declared_columns,
        &mut on_conflict_updates,
        Some(key_col_name),
        &crs,
        describing,
    )?;
    check_declared_int_ranges_in_assignments(declared_columns, &on_conflict_updates)?;
    check_declared_float_ranges_in_assignments(declared_columns, &on_conflict_updates)?;

    let mut entries = Vec::with_capacity(coerced_rows.len());
    let mut ttl_secs = Vec::with_capacity(coerced_rows.len());
    for row in &coerced_rows {
        // By name, for the same reason the exclusion rule above is: a
        // DEFAULT-materialized key column is appended to the row and has no
        // position in the statement's column list.
        let key_val = match row.iter().find(|(name, _)| name == key_col_name) {
            Some((_, value)) => value.clone(),
            None => SqlValue::Null,
        };
        let row_ttl = row
            .iter()
            .find(|(name, _)| name == "ttl")
            .and_then(|(_, value)| ttl_literal_secs(value));
        ttl_secs.push(row_ttl);
        let value_cols: Vec<(String, SqlValue)> = row
            .iter()
            .filter(|(name, _)| !excluded_from_value(name))
            .cloned()
            .collect();
        entries.push((key_val, value_cols));
    }
    Ok(vec![SqlPlan::KvInsert(KvInsertPlan {
        returning: None,
        collection: table_name,
        entries,
        ttl_secs,
        intent,
        on_conflict_updates,
        volatile_defaults,
    })])
}

/// The seconds a `ttl` literal names, `0` to clear the expiry. A fraction
/// under one second rounds up to one. `None` for a value that names no number.
fn ttl_literal_secs(value: &SqlValue) -> Option<u64> {
    let seconds = match value {
        SqlValue::Int(n) => return Some(u64::try_from(*n).unwrap_or(0)),
        SqlValue::Float(f) => *f,
        // A literal with a decimal point is an exact decimal.
        SqlValue::Decimal(d) => rust_decimal::prelude::ToPrimitive::to_f64(d)?,
        _ => return None,
    };
    if !seconds.is_finite() {
        None
    } else if seconds >= 1.0 {
        Some(seconds as u64)
    } else {
        Some(u64::from(seconds > 0.0))
    }
}

/// The column name a KV collection with no named primary key keys its rows
/// by.
const IMPLICIT_KEY_COLUMN: &str = "key";

/// Refuse a write that names the implicit `key` column on a KV collection
/// whose primary key is another column.
///
/// Such a collection stores every named cell in the row body. A `key` cell
/// there differs from the row's real key, and a reader that names the row by
/// it names the wrong row. A collection whose primary key is `key`, or one
/// with no named primary key, is unaffected.
pub(crate) fn refuse_implicit_key_column<'a>(
    collection: &str,
    pk_col: Option<&str>,
    columns: impl IntoIterator<Item = &'a str>,
) -> Result<()> {
    let Some(primary_key) = pk_col.filter(|pk| *pk != IMPLICIT_KEY_COLUMN) else {
        return Ok(());
    };
    if columns.into_iter().any(|name| name == IMPLICIT_KEY_COLUMN) {
        return Err(SqlError::KvImplicitKeyColumn {
            collection: collection.to_string(),
            column: IMPLICIT_KEY_COLUMN.to_string(),
            primary_key: primary_key.to_string(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod kv_on_conflict_range_tests {
    use sqlparser::ast;
    use sqlparser::ast::{Expr, Value, ValueWithSpan};
    use sqlparser::tokenizer::Span;

    use super::*;
    use crate::catalog::SqlCatalog;
    use nodedb_types::columnar::{FloatWidth, IntWidth};

    /// A catalog with no collections and no sequence state. These cases
    /// declare no DEFAULT, so no accessor is ever reached.
    struct NoCatalog;

    impl SqlCatalog for NoCatalog {
        fn get_collection(
            &self,
            _database_id: nodedb_types::DatabaseId,
            _name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, crate::catalog::SqlCatalogError> {
            Ok(None)
        }
    }

    fn string_column(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::String,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn int_column(name: &str, width: Option<IntWidth>) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::Int64,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: width,
            float_width: None,
        }
    }

    fn float_column(name: &str, width: Option<FloatWidth>) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::Float64,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: width,
        }
    }

    fn key_value_expr(key: &str) -> Expr {
        Expr::Value(ValueWithSpan {
            value: Value::SingleQuotedString(key.to_string()),
            span: Span::empty(),
        })
    }

    /// Build a single-row `INSERT ... ON CONFLICT (key) DO UPDATE SET ...`
    /// plan against a `key TEXT PRIMARY KEY` collection with `n INT` and
    /// `r REAL` columns, and return the result of range-checking `updates`.
    fn plan_with_on_conflict(updates: Vec<(String, SqlExpr)>) -> Result<Vec<SqlPlan>> {
        let declared = [
            string_column("key"),
            int_column("n", Some(IntWidth::I32)),
            float_column("r", Some(FloatWidth::F32)),
        ];
        build_kv_insert_plan(KvInsertParams {
            collection: "t".to_string(),
            columns: &["key".to_string()],
            rows_ast: &[ast::Parens::with_empty_span(vec![key_value_expr("a")])],
            intent: KvInsertIntent::Put,
            on_conflict_updates: updates,
            on_conflict_volatile: false,
            pk_col: Some("key"),
            declared_columns: &declared,
            catalog: &NoCatalog,
        })
    }

    #[test]
    fn on_conflict_int_beyond_declared_width_is_rejected() {
        let updates = vec![(
            "n".to_string(),
            SqlExpr::Literal(SqlValue::Int(9_876_543_210)),
        )];
        let err = plan_with_on_conflict(updates).expect_err("i32 column must reject overflow");
        assert!(matches!(err, SqlError::IntegerOutOfRange { .. }));
    }

    #[test]
    fn on_conflict_int_in_range_is_accepted() {
        let updates = vec![("n".to_string(), SqlExpr::Literal(SqlValue::Int(42)))];
        plan_with_on_conflict(updates).expect("in-range i32 literal must be accepted");
    }

    #[test]
    fn on_conflict_float_beyond_f32_range_is_rejected() {
        let updates = vec![("r".to_string(), SqlExpr::Literal(SqlValue::Float(1e300)))];
        let err = plan_with_on_conflict(updates).expect_err("real column must reject f32 overflow");
        assert!(matches!(err, SqlError::FloatOutOfRange { .. }));
    }

    /// Plan `INSERT INTO t (columns) VALUES ('a', ...)` against a KV
    /// collection keyed by `pk`, with `updates` as its ON CONFLICT SET.
    fn plan_keyed_by(
        pk: &str,
        columns: &[&str],
        updates: Vec<(String, SqlExpr)>,
    ) -> Result<Vec<SqlPlan>> {
        let declared = [string_column(pk), string_column("v")];
        let columns: Vec<String> = columns.iter().map(|c| c.to_string()).collect();
        let row: Vec<Expr> = columns.iter().map(|_| key_value_expr("a")).collect();
        build_kv_insert_plan(KvInsertParams {
            collection: "t".to_string(),
            columns: &columns,
            rows_ast: &[ast::Parens::with_empty_span(row)],
            intent: KvInsertIntent::Put,
            on_conflict_updates: updates,
            on_conflict_volatile: false,
            pk_col: Some(pk),
            declared_columns: &declared,
            catalog: &NoCatalog,
        })
    }

    fn is_implicit_key_refusal(err: &SqlError) -> bool {
        matches!(
            err,
            SqlError::KvImplicitKeyColumn { collection, column, primary_key }
                if collection == "t" && column == "key" && primary_key == "k"
        )
    }

    #[test]
    fn a_key_cell_on_a_collection_keyed_by_another_column_is_refused() {
        let err = plan_keyed_by("k", &["k", "key", "v"], Vec::new()).expect_err("ambiguous key");
        assert!(is_implicit_key_refusal(&err), "got {err:?}");
    }

    #[test]
    fn an_on_conflict_key_assignment_is_refused() {
        let updates = vec![(
            "key".to_string(),
            SqlExpr::Literal(SqlValue::String("decoy".into())),
        )];
        let err = plan_keyed_by("k", &["k", "v"], updates).expect_err("ambiguous key");
        assert!(is_implicit_key_refusal(&err), "got {err:?}");
    }

    #[test]
    fn a_collection_keyed_by_key_writes_key() {
        plan_keyed_by("key", &["key", "v"], Vec::new()).expect("key is the primary key");
    }

    #[test]
    fn a_write_through_the_primary_key_is_accepted() {
        plan_keyed_by("k", &["k", "v"], Vec::new()).expect("no implicit key cell");
    }

    #[test]
    fn on_conflict_float_rounding_is_accepted() {
        // Pinned per `check_declared_float_ranges`: narrowing to f32 rounds,
        // it does not reject, so a future change must not tighten this.
        let updates = vec![("r".to_string(), SqlExpr::Literal(SqlValue::Float(1.1)))];
        plan_with_on_conflict(updates).expect("rounding into f32 must not be rejected");
    }

    #[test]
    fn multi_row_kv_insert_records_per_row_ttl_secs() {
        let declared = [string_column("key"), string_column("value")];
        let columns = vec!["key".to_string(), "value".to_string(), "ttl".to_string()];
        let num_expr = |n: &str| {
            Expr::Value(ValueWithSpan {
                value: Value::Number(n.to_string(), false),
                span: Span::empty(),
            })
        };
        let neg_expr = |n: &str| Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: Box::new(num_expr(n)),
        };
        let null_expr = Expr::Value(ValueWithSpan {
            value: Value::Null,
            span: Span::empty(),
        });
        let rows_ast = vec![
            ast::Parens::with_empty_span(vec![
                key_value_expr("k1"),
                key_value_expr("v1"),
                num_expr("60"),
            ]),
            ast::Parens::with_empty_span(vec![
                key_value_expr("k2"),
                key_value_expr("v2"),
                null_expr,
            ]),
            ast::Parens::with_empty_span(vec![
                key_value_expr("k3"),
                key_value_expr("v3"),
                neg_expr("5"),
            ]),
            ast::Parens::with_empty_span(vec![
                key_value_expr("k4"),
                key_value_expr("v4"),
                num_expr("120"),
            ]),
        ];
        let plans = build_kv_insert_plan(KvInsertParams {
            collection: "cache".to_string(),
            columns: &columns,
            rows_ast: &rows_ast,
            intent: KvInsertIntent::Insert,
            on_conflict_updates: Vec::new(),
            on_conflict_volatile: false,
            pk_col: Some("key"),
            declared_columns: &declared,
            catalog: &NoCatalog,
        })
        .expect("plan multi-row kv insert");
        assert_eq!(plans.len(), 1);
        let SqlPlan::KvInsert(plan) = &plans[0] else {
            panic!("expected KvInsert");
        };
        assert_eq!(plan.ttl_secs, vec![Some(60), None, Some(0), Some(120)]);
    }
}

#[cfg(test)]
mod ttl_literal_tests {
    use super::*;

    #[test]
    fn a_decimal_ttl_literal_is_read_as_seconds() {
        let decimal = |text: &str| SqlValue::Decimal(text.parse().expect("decimal"));
        assert_eq!(ttl_literal_secs(&decimal("5000.5")), Some(5000));
        assert_eq!(ttl_literal_secs(&decimal("0.0")), Some(0));
        assert_eq!(ttl_literal_secs(&decimal("0.5")), Some(1));
        assert_eq!(ttl_literal_secs(&SqlValue::Int(-3)), Some(0));
        assert_eq!(ttl_literal_secs(&SqlValue::Null), None);
    }
}
