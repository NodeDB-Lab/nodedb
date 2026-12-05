// SPDX-License-Identifier: BUSL-1.1

//! Helpers shared by [`super::update::convert_update`] and
//! [`super::delete::convert_delete`]: edge-bearing detection and
//! PK-effective-filter synthesis.

use nodedb_sql::types::{Filter, SqlValue};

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
    if !filter_bytes.is_empty() || target_keys.is_empty() {
        return Ok(filter_bytes);
    }
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    let pk_filters = match target_keys {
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
}
