// SPDX-License-Identifier: BUSL-1.1

//! Control-Plane helpers for `GENERATED ALWAYS AS (...) STORED` columns on
//! engines whose rows are materialized or updated via `sql_plan_convert`
//! (`columnar`, `kv`, `spatial`, `timeseries`).
//!
//! Keeps Control-Plane lowering free of any `data::executor` dependency.

use std::collections::HashMap;

use nodedb_physical::physical_plan::GeneratedColumnSpec;
use nodedb_physical::physical_plan::document::UpdateValue;
use nodedb_query::expr::SqlExpr as QueryExpr;
use nodedb_sql::types::SqlValue;
use nodedb_types::Value;

use crate::control::planner::sql_plan_convert::convert::ConvertContext;

/// Upper bound on AST nodes emitted when substituting UPDATE assignments into
/// generated-column expressions (guards against exponential blow-up on deep
/// chained generated columns).
const MAX_SUBSTITUTE_NODES: usize = 1024;

/// Load generated-column evaluation specs for `collection` from the committed
/// catalog (empty outside Execute or when absent).
pub(in crate::control::planner::sql_plan_convert) fn generated_specs_for(
    ctx: &ConvertContext,
    collection: &str,
) -> crate::Result<Vec<GeneratedColumnSpec>> {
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

/// Topological evaluation order for `specs` (Kahn's algorithm, ASCII
/// case-insensitive dependency matching, detects cycles).
pub(in crate::control::planner::sql_plan_convert) fn generated_eval_order(
    collection: &str,
    specs: &[GeneratedColumnSpec],
) -> crate::Result<Vec<usize>> {
    let n = specs.len();
    let mut in_degree = vec![0usize; n];
    let mut adj: Vec<Vec<usize>> = vec![Vec::new(); n];
    let name_to_idx: HashMap<String, usize> = specs
        .iter()
        .enumerate()
        .map(|(i, s)| (s.name.to_ascii_lowercase(), i))
        .collect();
    for (i, spec) in specs.iter().enumerate() {
        for dep in &spec.depends_on {
            if let Some(&j) = name_to_idx.get(&dep.to_ascii_lowercase()) {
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

/// Materialize all `GENERATED ALWAYS AS` columns for a batch of INSERT rows,
/// computing `generated_eval_order` once per batch.
pub(in crate::control::planner::sql_plan_convert) fn materialize_generated_rows(
    collection: &str,
    specs: &[GeneratedColumnSpec],
    rows: &[&Vec<(String, SqlValue)>],
) -> crate::Result<Vec<Vec<(String, SqlValue)>>> {
    if specs.is_empty() {
        return Ok(rows.iter().map(|r| (*r).clone()).collect());
    }
    let order = generated_eval_order(collection, specs)?;
    let generated_names: Vec<String> = specs.iter().map(|s| s.name.clone()).collect();
    let crs = nodedb_crs::CrsContext::builtin_only();
    rows.iter()
        .map(|row| {
            materialize_row_inner(collection, specs, &generated_names, &order, &crs, None, row)
        })
        .collect()
}

/// Materialize all `GENERATED ALWAYS AS` columns for one INSERT row using a
/// precomputed evaluation order. When `pk` is `Some((col, val))` (used by KV),
/// the key column is exposed to generated expressions without duplicating it
/// into the returned body columns unless already declared in `row`.
pub(in crate::control::planner::sql_plan_convert) fn materialize_generated_row_with_pk(
    collection: &str,
    specs: &[GeneratedColumnSpec],
    order: &[usize],
    pk: Option<(&str, &SqlValue)>,
    row: &[(String, SqlValue)],
) -> crate::Result<Vec<(String, SqlValue)>> {
    if specs.is_empty() {
        return Ok(row.to_vec());
    }
    let generated_names: Vec<String> = specs.iter().map(|s| s.name.clone()).collect();
    let crs = nodedb_crs::CrsContext::builtin_only();
    materialize_row_inner(collection, specs, &generated_names, order, &crs, pk, row)
}

fn materialize_row_inner(
    collection: &str,
    specs: &[GeneratedColumnSpec],
    generated_names: &[String],
    order: &[usize],
    crs: &nodedb_crs::CrsContext<'_>,
    pk: Option<(&str, &SqlValue)>,
    row: &[(String, SqlValue)],
) -> crate::Result<Vec<(String, SqlValue)>> {
    crate::control::security::catalog::collection_generated::refuse_generated_write(
        collection,
        generated_names,
        row.iter().map(|(name, _)| name.as_str()),
    )?;

    let mut out = row.to_vec();
    let mut doc_map: HashMap<String, Value> =
        HashMap::with_capacity(row.len() + usize::from(pk.is_some()));
    if let Some((pk_col, pk_val)) = pk {
        let ndb = nodedb_sql::query_expr::sql_value_to_value(pk_val).map_err(|e| {
            crate::Error::BadRequest {
                detail: e.to_string(),
            }
        })?;
        doc_map.insert(pk_col.clone_into_lower(), ndb.clone());
        if pk_col.bytes().any(|b| b.is_ascii_uppercase()) {
            doc_map.insert(pk_col.to_string(), ndb);
        }
    }
    for (name, val) in row {
        let ndb = nodedb_sql::query_expr::sql_value_to_value(val).map_err(|e| {
            crate::Error::BadRequest {
                detail: e.to_string(),
            }
        })?;
        let lower = name.to_ascii_lowercase();
        doc_map.insert(lower, ndb.clone());
        if name.bytes().any(|b| b.is_ascii_uppercase()) {
            doc_map.insert(name.clone(), ndb);
        }
    }

    let mut doc_val = Value::Object(doc_map);
    for &idx in order {
        let spec = &specs[idx];
        let result = spec
            .expr
            .eval(&doc_val, crs)
            .map_err(|e| crate::Error::BadRequest {
                detail: format!(
                    "generated column '{}' on '{collection}' failed: {e}",
                    spec.name
                ),
            })?;
        let sql_val = crate::control::planner::context::query::nodedb_value_to_sql_value(&result)?;
        if let Value::Object(ref mut map) = doc_val {
            map.insert(spec.name.to_ascii_lowercase(), result.clone());
            if spec.name.bytes().any(|b| b.is_ascii_uppercase()) {
                map.insert(spec.name.clone(), result);
            }
        }
        out.push((spec.name.clone(), sql_val));
    }
    Ok(out)
}

trait StrLowerExt {
    fn clone_into_lower(&self) -> String;
}

impl StrLowerExt for str {
    fn clone_into_lower(&self) -> String {
        self.to_ascii_lowercase()
    }
}

/// Append recomputed `UpdateValue::Expr` assignments for any generated column
/// whose dependencies are modified by `updates` (in topological order, ASCII
/// case-insensitive). Refuses direct updates to generated columns (`428C9`).
pub(in crate::control::planner::sql_plan_convert) fn append_generated_updates(
    collection: &str,
    specs: &[GeneratedColumnSpec],
    updates: &mut Vec<(String, UpdateValue)>,
) -> crate::Result<()> {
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
                let decoded: Value = nodedb_types::value_from_msgpack(bytes).map_err(|e| {
                    crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!("decode update literal for '{name}': {e}"),
                    }
                })?;
                QueryExpr::Literal(decoded)
            }
            UpdateValue::Expr(expr) => expr.clone(),
        };
        env.insert(name.to_ascii_lowercase(), expr);
    }

    let order = generated_eval_order(collection, specs)?;
    for idx in order {
        let spec = &specs[idx];
        let affected = spec
            .depends_on
            .iter()
            .any(|dep| env.contains_key(&dep.to_ascii_lowercase()));
        if !affected {
            continue;
        }
        let mut nodes = 0usize;
        let substituted =
            substitute_query_expr(collection, &spec.name, &spec.expr, &env, &mut nodes)?;
        env.insert(spec.name.to_ascii_lowercase(), substituted.clone());
        updates.push((spec.name.clone(), UpdateValue::Expr(substituted)));
    }
    Ok(())
}

fn substitute_query_expr(
    collection: &str,
    col_name: &str,
    expr: &QueryExpr,
    env: &HashMap<String, QueryExpr>,
    nodes: &mut usize,
) -> crate::Result<QueryExpr> {
    use QueryExpr as Q;
    *nodes = nodes.saturating_add(1);
    if *nodes > MAX_SUBSTITUTE_NODES {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "generated column '{col_name}' on '{collection}' exceeds maximum expression \
                 substitution size ({MAX_SUBSTITUTE_NODES} nodes)"
            ),
        });
    }
    Ok(match expr {
        Q::Column(name) => env
            .get(&name.to_ascii_lowercase())
            .cloned()
            .unwrap_or_else(|| expr.clone()),
        Q::Literal(_) | Q::OldColumn(_) | Q::ExcludedColumn(_) => expr.clone(),
        Q::BinaryOp { left, op, right } => Q::BinaryOp {
            left: Box::new(substitute_query_expr(
                collection, col_name, left, env, nodes,
            )?),
            op: *op,
            right: Box::new(substitute_query_expr(
                collection, col_name, right, env, nodes,
            )?),
        },
        Q::Negate(inner) => Q::Negate(Box::new(substitute_query_expr(
            collection, col_name, inner, env, nodes,
        )?)),
        Q::Function { name, args } => Q::Function {
            name: name.clone(),
            args: args
                .iter()
                .map(|a| substitute_query_expr(collection, col_name, a, env, nodes))
                .collect::<crate::Result<_>>()?,
        },
        Q::Cast {
            expr: inner,
            to_type,
        } => Q::Cast {
            expr: Box::new(substitute_query_expr(
                collection, col_name, inner, env, nodes,
            )?),
            to_type: *to_type,
        },
        Q::Case {
            operand,
            when_thens,
            else_expr,
        } => Q::Case {
            operand: operand
                .as_ref()
                .map(|op| substitute_query_expr(collection, col_name, op, env, nodes).map(Box::new))
                .transpose()?,
            when_thens: when_thens
                .iter()
                .map(|(c, v)| {
                    Ok((
                        substitute_query_expr(collection, col_name, c, env, nodes)?,
                        substitute_query_expr(collection, col_name, v, env, nodes)?,
                    ))
                })
                .collect::<crate::Result<_>>()?,
            else_expr: else_expr
                .as_ref()
                .map(|e| substitute_query_expr(collection, col_name, e, env, nodes).map(Box::new))
                .transpose()?,
        },
        Q::Coalesce(exprs) => Q::Coalesce(
            exprs
                .iter()
                .map(|e| substitute_query_expr(collection, col_name, e, env, nodes))
                .collect::<crate::Result<_>>()?,
        ),
        Q::NullIf(a, b) => Q::NullIf(
            Box::new(substitute_query_expr(collection, col_name, a, env, nodes)?),
            Box::new(substitute_query_expr(collection, col_name, b, env, nodes)?),
        ),
        Q::IsNull {
            expr: inner,
            negated,
        } => Q::IsNull {
            expr: Box::new(substitute_query_expr(
                collection, col_name, inner, env, nodes,
            )?),
            negated: *negated,
        },
        Q::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Q::QuantifiedCompare {
            left: Box::new(substitute_query_expr(
                collection, col_name, left, env, nodes,
            )?),
            op: *op,
            all: *all,
            right: Box::new(substitute_query_expr(
                collection, col_name, right, env, nodes,
            )?),
        },
    })
}
