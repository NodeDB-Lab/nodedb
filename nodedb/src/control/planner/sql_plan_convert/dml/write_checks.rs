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

/// Load generated-column evaluation specs for `collection` from the committed
/// catalog (empty outside Execute or when absent).
pub(in crate::control::planner::sql_plan_convert) fn generated_specs_for(
    ctx: &ConvertContext,
    collection: &str,
) -> crate::Result<Vec<nodedb_physical::physical_plan::GeneratedColumnSpec>> {
    if ctx.is_metadata() {
        return Ok(Vec::new());
    }
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(Vec::new());
    };
    let key = ctx.collection_key(collection);
    let Some(stored) = credentials.catalog().get_collection(
        key.database_id(),
        ctx.tenant_id.as_u64(),
        key.name(),
    )?
    else {
        return Ok(Vec::new());
    };
    Ok(
        crate::control::server::shared::ddl::neutral::collection::enforcement::build_generated_column_specs(&stored),
    )
}

/// Materialize all `GENERATED ALWAYS AS` columns for one INSERT row in
/// dependency order. Refuses any row that explicitly supplies a generated
/// column with SQLSTATE `428C9`.
pub(in crate::control::planner::sql_plan_convert) fn materialize_generated_row(
    collection: &str,
    specs: &[nodedb_physical::physical_plan::GeneratedColumnSpec],
    row: &[(String, SqlValue)],
) -> crate::Result<Vec<(String, SqlValue)>> {
    if specs.is_empty() {
        return Ok(row.to_vec());
    }
    let names: Vec<String> = specs.iter().map(|s| s.name.clone()).collect();
    crate::control::security::catalog::collection_generated::refuse_generated_write(
        collection,
        &names,
        row.iter().map(|(name, _)| name.as_str()),
    )?;

    let mut out = row.to_vec();
    let mut doc_map: HashMap<String, nodedb_types::Value> = HashMap::with_capacity(row.len());
    for (name, val) in row {
        let ndb = nodedb_sql::query_expr::sql_value_to_value(val).map_err(|e| {
            crate::Error::BadRequest {
                detail: e.to_string(),
            }
        })?;
        doc_map.insert(name.clone(), ndb);
    }

    let order = generated_eval_order(collection, specs)?;
    let crs = nodedb_crs::CrsContext::builtin_only();
    for idx in order {
        let spec = &specs[idx];
        let doc_val = nodedb_types::Value::Object(doc_map.clone());
        let result = spec
            .expr
            .eval(&doc_val, &crs)
            .map_err(|e| crate::Error::BadRequest {
                detail: format!(
                    "generated column '{}' on '{collection}' failed: {e}",
                    spec.name
                ),
            })?;
        let sql_val = crate::control::planner::context::query::nodedb_value_to_sql_value(&result)?;
        doc_map.insert(spec.name.clone(), result);
        out.push((spec.name.clone(), sql_val));
    }
    Ok(out)
}

/// Topological evaluation order for `specs` (Kahn's algorithm, detects cycles).
/// Keeps Control-Plane lowering free of any `data::executor` dependency.
fn generated_eval_order(
    collection: &str,
    specs: &[nodedb_physical::physical_plan::GeneratedColumnSpec],
) -> crate::Result<Vec<usize>> {
    let n = specs.len();
    let mut in_degree = vec![0usize; n];
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
    let name_to_idx: HashMap<&str, usize> = specs
        .iter()
        .enumerate()
        .map(|(i, s)| (s.name.as_str(), i))
        .collect();
    for (i, spec) in specs.iter().enumerate() {
        for dep in &spec.depends_on {
            if let Some(&j) = name_to_idx.get(dep.as_str()) {
                adj[j].push(i);
                in_degree[i] += 1;
            }
        }
    }
    let mut queue: Vec<usize> = (0..n).filter(|&i| in_degree[i] == 0).collect();
    let mut order = Vec::with_capacity(n);
    while let Some(node) = queue.pop() {
        order.push(node);
        for &next in &adj[node] {
            in_degree[next] -= 1;
            if in_degree[next] == 0 {
                queue.push(next);
            }
        }
    }
    if order.len() != n {
        return Err(crate::Error::BadRequest {
            detail: format!("cyclic generated column dependency on '{collection}'"),
        });
    }
    Ok(order)
}

/// Append recomputed `UpdateValue::Expr` assignments for any generated column
/// whose dependencies are modified by `updates` (in topological order).
///
/// Each reference to an updated column inside a generated expression is
/// substituted with that column's new expression/literal, so evaluating the
/// generated assignment against the pre-update row produces the exact
/// post-update value without touching wire formats or Data Plane handlers.
pub(in crate::control::planner::sql_plan_convert::dml) fn append_generated_updates(
    collection: &str,
    specs: &[nodedb_physical::physical_plan::GeneratedColumnSpec],
    updates: &mut Vec<(
        String,
        nodedb_physical::physical_plan::document::UpdateValue,
    )>,
) -> crate::Result<()> {
    use nodedb_physical::physical_plan::document::UpdateValue;
    use nodedb_query::expr::SqlExpr as QueryExpr;

    if specs.is_empty() || updates.is_empty() {
        return Ok(());
    }
    let names: Vec<String> = specs.iter().map(|s| s.name.clone()).collect();
    crate::control::security::catalog::collection_generated::refuse_generated_write(
        collection,
        &names,
        updates.iter().map(|(name, _)| name.as_str()),
    )?;

    let mut env: HashMap<String, QueryExpr> = HashMap::new();
    for (name, val) in updates.iter() {
        let expr = match val {
            UpdateValue::Literal(bytes) => {
                let decoded: nodedb_types::Value = nodedb_types::value_from_msgpack(bytes)
                    .map_err(|e| crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!("decode update literal for '{name}': {e}"),
                    })?;
                QueryExpr::Literal(decoded)
            }
            UpdateValue::Expr(expr) => expr.clone(),
        };
        env.insert(name.clone(), expr);
    }

    let order = generated_eval_order(collection, specs)?;
    for idx in order {
        let spec = &specs[idx];
        let affected = spec.depends_on.iter().any(|dep| env.contains_key(dep));
        if !affected {
            continue;
        }
        let substituted = substitute_query_expr(&spec.expr, &env);
        env.insert(spec.name.clone(), substituted.clone());
        updates.push((spec.name.clone(), UpdateValue::Expr(substituted)));
    }
    Ok(())
}

fn substitute_query_expr(
    expr: &nodedb_query::expr::SqlExpr,
    env: &HashMap<String, nodedb_query::expr::SqlExpr>,
) -> nodedb_query::expr::SqlExpr {
    use nodedb_query::expr::SqlExpr as Q;
    match expr {
        Q::Column(name) => env.get(name).cloned().unwrap_or_else(|| expr.clone()),
        Q::Literal(_) | Q::OldColumn(_) | Q::ExcludedColumn(_) => expr.clone(),
        Q::BinaryOp { left, op, right } => Q::BinaryOp {
            left: Box::new(substitute_query_expr(left, env)),
            op: *op,
            right: Box::new(substitute_query_expr(right, env)),
        },
        Q::Negate(inner) => Q::Negate(Box::new(substitute_query_expr(inner, env))),
        Q::Function { name, args } => Q::Function {
            name: name.clone(),
            args: args.iter().map(|a| substitute_query_expr(a, env)).collect(),
        },
        Q::Cast {
            expr: inner,
            to_type,
        } => Q::Cast {
            expr: Box::new(substitute_query_expr(inner, env)),
            to_type: *to_type,
        },
        Q::Case {
            operand,
            when_thens,
            else_expr,
        } => Q::Case {
            operand: operand
                .as_ref()
                .map(|op| Box::new(substitute_query_expr(op, env))),
            when_thens: when_thens
                .iter()
                .map(|(c, v)| (substitute_query_expr(c, env), substitute_query_expr(v, env)))
                .collect(),
            else_expr: else_expr
                .as_ref()
                .map(|e| Box::new(substitute_query_expr(e, env))),
        },
        Q::Coalesce(exprs) => Q::Coalesce(
            exprs
                .iter()
                .map(|e| substitute_query_expr(e, env))
                .collect(),
        ),
        Q::NullIf(a, b) => Q::NullIf(
            Box::new(substitute_query_expr(a, env)),
            Box::new(substitute_query_expr(b, env)),
        ),
        Q::IsNull {
            expr: inner,
            negated,
        } => Q::IsNull {
            expr: Box::new(substitute_query_expr(inner, env)),
            negated: *negated,
        },
        Q::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Q::QuantifiedCompare {
            left: Box::new(substitute_query_expr(left, env)),
            op: *op,
            all: *all,
            right: Box::new(substitute_query_expr(right, env)),
        },
    }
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
        detail: format!("null value in column '{column}' violates not-null constraint"),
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
