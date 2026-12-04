// SPDX-License-Identifier: BUSL-1.1

//! Write checks the DML converters run on the rows and assignments a
//! statement supplies:
//! - A row that supplies a generated column is refused with SQLSTATE `428C9`.
//! - A write that leaves a `NOT NULL` column NULL or omitted is refused with
//!   SQLSTATE `23502` (during Execute, never Metadata/Describe).

use std::collections::HashMap;

use nodedb_sql::types::{SqlExpr, SqlValue, VectorPrimaryRow};
use nodedb_types::{CollectionType, DocumentMode};

use super::super::convert::ConvertContext;

/// Refuse a statement whose rows supply a generated column.
pub(in crate::control::planner::sql_plan_convert::dml) fn refuse_generated_cells(
    collection: &str,
    generated: &[String],
    rows: &[Vec<(String, SqlValue)>],
) -> crate::Result<()> {
    for row in rows {
        crate::control::security::catalog::collection_generated::refuse_generated_write(
            collection,
            generated,
            row.iter().map(|(name, _)| name.as_str()),
        )?;
    }
    Ok(())
}

/// Non-nullable column names declared on `collection` (excluding generated,
/// internal `_rowid`, and bitemporal system/valid-time columns).
fn required_non_null_columns(
    ctx: &ConvertContext,
    collection: &str,
) -> crate::Result<(Vec<String>, Option<String>)> {
    if ctx.is_metadata() {
        return Ok((Vec::new(), None));
    }
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok((Vec::new(), None));
    };
    let key = ctx.collection_key(collection);
    let Some(stored) = credentials.catalog().get_collection(
        key.database_id(),
        ctx.tenant_id.as_u64(),
        key.name(),
    )?
    else {
        return Ok((Vec::new(), None));
    };

    let generated = stored.generated_columns();
    let is_skipped = |name: &str| {
        name == nodedb_types::ROWID_COLUMN
            || nodedb_types::columnar::schema::is_reserved_bitemporal_column(name)
            || nodedb_types::columnar::schema::TS_AUDIT_COLUMNS.contains(&name)
            || name == nodedb_types::columnar::schema::TS_SERIES
            || generated.iter().any(|g| g == name)
    };

    let mut kv_pk = None;
    let required = match &stored.collection_type {
        CollectionType::Document(DocumentMode::Strict(schema)) => schema
            .columns
            .iter()
            .filter(|c| !c.nullable && !is_skipped(&c.name))
            .map(|c| c.name.clone())
            .collect(),
        CollectionType::KeyValue(config) => {
            kv_pk = config
                .schema
                .columns
                .iter()
                .find(|c| c.primary_key)
                .map(|c| c.name.clone());
            config
                .schema
                .columns
                .iter()
                .filter(|c| !c.nullable && !is_skipped(&c.name) && c.name != "ttl")
                .map(|c| c.name.clone())
                .collect()
        }
        CollectionType::Document(DocumentMode::Schemaless) | CollectionType::Columnar(_) => stored
            .fields
            .iter()
            .filter(|(name, type_str)| {
                !is_skipped(name) && {
                    let (_, is_pk, is_not_null, _) =
                        nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full(type_str);
                    is_pk || is_not_null
                }
            })
            .map(|(name, _)| name.clone())
            .collect(),
    };
    Ok((required, kv_pk))
}

fn not_null_violation(collection: &str, column: &str) -> crate::Error {
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "not_null".to_string(),
        detail: format!("null value in column \"{column}\" violates not-null constraint"),
    }
}

/// Refuse any row in `rows` that leaves a declared `NOT NULL` column missing
/// or explicitly `NULL`.
pub(in crate::control::planner::sql_plan_convert) fn check_not_null_rows(
    ctx: &ConvertContext,
    user_collection: &str,
    rows: &[Vec<(String, SqlValue)>],
) -> crate::Result<()> {
    let (required, _) = required_non_null_columns(ctx, user_collection)?;
    if required.is_empty() {
        return Ok(());
    }
    for row in rows {
        for col in &required {
            let missing_or_null = match row.iter().find(|(name, _)| name == col) {
                Some((_, SqlValue::Null)) | None => true,
                Some((_, _)) => false,
            };
            if missing_or_null {
                return Err(not_null_violation(user_collection, col));
            }
        }
    }
    Ok(())
}

/// Refuse any KV entry that leaves a declared `NOT NULL` column missing or `NULL`.
pub(in crate::control::planner::sql_plan_convert) fn check_not_null_kv_entries(
    ctx: &ConvertContext,
    user_collection: &str,
    entries: &[(SqlValue, Vec<(String, SqlValue)>)],
) -> crate::Result<()> {
    let (required, kv_pk) = required_non_null_columns(ctx, user_collection)?;
    if required.is_empty() {
        return Ok(());
    }
    let key_col = kv_pk.as_deref().unwrap_or("key");
    for (key_val, value_cols) in entries {
        for col in &required {
            let missing_or_null = if col == key_col {
                matches!(key_val, SqlValue::Null)
            } else {
                match value_cols.iter().find(|(name, _)| name == col) {
                    Some((_, SqlValue::Null)) | None => true,
                    Some((_, _)) => false,
                }
            };
            if missing_or_null {
                return Err(not_null_violation(user_collection, col));
            }
        }
    }
    Ok(())
}

/// Refuse any vector-primary row that leaves a declared `NOT NULL` payload
/// column missing or `NULL`.
pub(in crate::control::planner::sql_plan_convert) fn check_not_null_vector_primary_rows(
    ctx: &ConvertContext,
    user_collection: &str,
    vector_field: &str,
    rows: &[VectorPrimaryRow],
) -> crate::Result<()> {
    let (required, _) = required_non_null_columns(ctx, user_collection)?;
    if required.is_empty() {
        return Ok(());
    }
    for row in rows {
        for col in &required {
            if col == vector_field {
                continue;
            }
            if is_map_missing_or_null(&row.payload_fields, col) {
                return Err(not_null_violation(user_collection, col));
            }
        }
    }
    Ok(())
}

fn is_map_missing_or_null(map: &HashMap<String, SqlValue>, col: &str) -> bool {
    matches!(map.get(col), None | Some(SqlValue::Null))
}

/// Refuse any `SET col = NULL` assignment targeting a declared `NOT NULL`
/// column.
pub(in crate::control::planner::sql_plan_convert) fn check_not_null_assignments(
    ctx: &ConvertContext,
    user_collection: &str,
    assignments: &[(String, SqlExpr)],
) -> crate::Result<()> {
    let (required, _) = required_non_null_columns(ctx, user_collection)?;
    if required.is_empty() {
        return Ok(());
    }
    for (field, expr) in assignments {
        if required.iter().any(|c| c == field) && matches!(expr, SqlExpr::Literal(SqlValue::Null)) {
            return Err(not_null_violation(user_collection, field));
        }
    }
    Ok(())
}

/// Check `NOT NULL` on a `MERGE ... INSERT` arm: every required column must
/// appear in `columns` with a non-`NULL` literal (non-literal expressions are
/// deferred to runtime evaluation).
pub(in crate::control::planner::sql_plan_convert) fn check_not_null_merge_insert(
    ctx: &ConvertContext,
    user_collection: &str,
    columns: &[String],
    values: &[SqlExpr],
) -> crate::Result<()> {
    let (required, _) = required_non_null_columns(ctx, user_collection)?;
    if required.is_empty() {
        return Ok(());
    }
    for col in &required {
        let pos = columns.iter().position(|c| c == col);
        let invalid = match pos.and_then(|i| values.get(i)) {
            None | Some(SqlExpr::Literal(SqlValue::Null)) => true,
            Some(_) => false,
        };
        if invalid {
            return Err(not_null_violation(user_collection, col));
        }
    }
    Ok(())
}
