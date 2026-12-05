// SPDX-License-Identifier: BUSL-1.1

//! Helpers shared by [`super::update::convert_update`] and
//! [`super::delete::convert_delete`]: edge-bearing detection and
//! PK-effective-filter synthesis.

use std::borrow::Cow;

use nodedb_sql::types::{BinaryOp, CompareOp, Filter, FilterExpr, SqlExpr, SqlValue};

use crate::control::planner::sql_plan_convert::convert::ConvertContext;
use crate::control::planner::sql_plan_convert::filter::serialize_filters;
use crate::control::planner::sql_plan_convert::value::sql_value_to_string;

/// Returns `true` when the schemaless-document `collection` (already
/// db-qualified by the caller) carries implicit edges, mirroring the
/// edge-bearing gate in `execute.rs`.
///
/// A genuine catalog READ error propagates (misrouting a delete on a real I/O
/// fault will silently skip edge cleanup → dangling edges). An ABSENT
/// credential store or catalog, or an absent collection row (`Ok(None)`), is
/// treated as non-edge-bearing (`Ok(false)`).
pub(super) fn document_collection_is_edge_bearing(
    ctx: &ConvertContext,
    collection: &str,
) -> crate::Result<bool> {
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(false);
    };
    // The catalog keys collections by the bare name.
    let catalog = credentials.catalog();
    let bare = nodedb_types::CollectionKey::from_qualified_str(ctx.database_id, collection)?.name();
    Ok(catalog
        .get_collection(ctx.database_id, ctx.tenant_id.as_u64(), bare)?
        .map(|c| c.has_implicit_edges)
        .unwrap_or(false))
}

/// Returns `true` when `collection` (db-qualified by the caller) is a clone
/// that still reads through to its source: `Shadowed` or `Materializing`.
/// Its writes copy rows up one point op at a time, so a write to it keeps
/// its point form.
///
/// A catalog read error propagates. An absent credential store, catalog row,
/// or clone source is `Ok(false)`.
pub(super) fn document_collection_is_shadowed_clone(
    ctx: &ConvertContext,
    collection: &str,
) -> crate::Result<bool> {
    let Some(credentials) = ctx.credentials.as_ref() else {
        return Ok(false);
    };
    let bare = nodedb_types::CollectionKey::from_qualified_str(ctx.database_id, collection)?.name();
    Ok(credentials
        .catalog()
        .get_collection(ctx.database_id, ctx.tenant_id.as_u64(), bare)?
        .is_some_and(|c| {
            c.cloned_from.is_some()
                && !matches!(c.clone_status, nodedb_types::CloneStatus::Materialized)
        }))
}

pub(super) fn filter_non_null_keys(target_keys: &[SqlValue]) -> Cow<'_, [SqlValue]> {
    if target_keys.iter().any(|k| matches!(k, SqlValue::Null)) {
        Cow::Owned(
            target_keys
                .iter()
                .filter(|k| !matches!(k, SqlValue::Null))
                .cloned()
                .collect(),
        )
    } else {
        Cow::Borrowed(target_keys)
    }
}

/// Whether `filters` is non-empty and reduces solely to `pk = NULL` or
/// `pk IN (NULL, ...)` disjunctions (zero matched rows without falling back to a
/// non-PK predicate).
pub(super) fn filters_match_only_null_pk(filters: &[Filter], pk_col: &str) -> bool {
    !filters.is_empty() && filters.iter().all(|f| filter_is_null_pk(f, pk_col))
}

fn filter_is_null_pk(filter: &Filter, pk_col: &str) -> bool {
    match &filter.expr {
        FilterExpr::Comparison {
            field,
            op: CompareOp::Eq,
            value,
        } => field.eq_ignore_ascii_case(pk_col) && matches!(value, SqlValue::Null),
        FilterExpr::InList { field, values } => {
            field.eq_ignore_ascii_case(pk_col) && values.iter().all(|v| matches!(v, SqlValue::Null))
        }
        FilterExpr::And(parts) | FilterExpr::Or(parts) => {
            !parts.is_empty() && parts.iter().all(|p| filter_is_null_pk(p, pk_col))
        }
        FilterExpr::Expr(expr) => sql_expr_is_null_pk(expr, pk_col),
        _ => false,
    }
}

fn is_pk_col_expr(expr: &SqlExpr, pk_col: &str) -> bool {
    matches!(expr, SqlExpr::Column { name, .. } if name.eq_ignore_ascii_case(pk_col))
}

fn sql_expr_is_null_pk(expr: &SqlExpr, pk_col: &str) -> bool {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Eq,
            right,
        } => {
            (is_pk_col_expr(left, pk_col)
                && matches!(right.as_ref(), SqlExpr::Literal(SqlValue::Null)))
                || (is_pk_col_expr(right, pk_col)
                    && matches!(left.as_ref(), SqlExpr::Literal(SqlValue::Null)))
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
        } => sql_expr_is_null_pk(left, pk_col) && sql_expr_is_null_pk(right, pk_col),
        SqlExpr::InList {
            expr: inner,
            list,
            negated: false,
        } => {
            is_pk_col_expr(inner, pk_col)
                && list
                    .iter()
                    .all(|item| matches!(item, SqlExpr::Literal(SqlValue::Null)))
        }
        _ => false,
    }
}

/// Effective filter for a PK-pre-resolved write (shared by the columnar UPDATE
/// path and the edge-bearing PK-equality DELETE path).
///
/// Prefers the user's serialized `WHERE` predicate (`filter_bytes`) verbatim.
/// Only when it is empty AND the planner pre-resolved `target_keys` does it
/// synthesize an equality filter (for 1 key) or a single `FilterOp::In` filter
/// (for multiple keys) on `"id"`. When `target_keys` is also empty (no WHERE
/// at all) the empty `filter_bytes` is returned as-is (match all) — so callers
/// that must NEVER match all rows (the DELETE gate) must only call this with a
/// non-empty `target_keys`, which then guarantees a non-empty result.
pub(super) fn pk_effective_filter(
    filter_bytes: Vec<u8>,
    target_keys: &[SqlValue],
) -> crate::Result<Vec<u8>> {
    let target_keys = filter_non_null_keys(target_keys);
    if !filter_bytes.is_empty() || target_keys.is_empty() {
        return Ok(filter_bytes);
    }
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    let pk_filters = match target_keys.as_ref() {
        [single] => vec![ScanFilter {
            field: "id".to_string(),
            op: FilterOp::Eq,
            value: nodedb_types::Value::String(sql_value_to_string(single)),
            clauses: Vec::new(),
            expr: None,
        }],
        many => vec![ScanFilter {
            field: "id".to_string(),
            op: FilterOp::In,
            value: nodedb_types::Value::Array(
                many.iter()
                    .map(|key| nodedb_types::Value::String(sql_value_to_string(key)))
                    .collect(),
            ),
            clauses: Vec::new(),
            expr: None,
        }],
    };
    zerompk::to_msgpack_vec(&pk_filters).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("pk filter encode: {e}"),
    })
}

/// Build the filter bytes for an edge-bearing PK-equality DELETE routed as a
/// `BulkDelete`. Thin wrapper over [`pk_effective_filter`]: serializes the
/// user's `WHERE` predicate, then defers to the shared synthesis. The DELETE
/// gate only calls this with a non-empty `target_keys`, so the result is NEVER
/// an empty filter (which will match ALL rows).
pub(super) fn delete_effective_filter(
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> crate::Result<Vec<u8>> {
    pk_effective_filter(serialize_filters(filters)?, target_keys)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_effective_filter_never_empty_for_non_empty_keys() {
        let keys = vec![
            SqlValue::String("a".to_string()),
            SqlValue::String("b".to_string()),
        ];
        let bytes = delete_effective_filter(&[], &keys).expect("synthesize filter");
        assert!(!bytes.is_empty());
        let decoded: Vec<crate::bridge::scan_filter::ScanFilter> =
            zerompk::from_msgpack(&bytes).expect("decode filters");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].op, crate::bridge::scan_filter::FilterOp::In);
    }

    #[test]
    fn filters_match_only_null_pk_distinguishes_pk_null_from_other_predicates() {
        let eq_null = vec![Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "id".into(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(SqlValue::Null)),
            }),
        }];
        assert!(filters_match_only_null_pk(&eq_null, "id"));
        assert!(!filters_match_only_null_pk(&[], "id"));

        let non_pk = vec![Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "title".into(),
                }),
                op: BinaryOp::Eq,
                right: Box::new(SqlExpr::Literal(SqlValue::String("t1".into()))),
            }),
        }];
        assert!(!filters_match_only_null_pk(&non_pk, "id"));
    }
}
