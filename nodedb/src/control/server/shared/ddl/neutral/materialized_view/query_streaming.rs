// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `SELECT * FROM <streaming_mv>` reader.
//!
//! Streaming materialized views live in `state.mv_registry` rather than
//! `SystemCatalog::collections`. Intercepting `SELECT * FROM <mv>` here serves
//! live rows from `MvState::read_results_with_status` after checking `Read`
//! permission on the MV.

use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::state::SharedState;
use crate::event::streaming_mv::group_key::decode_group_key;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};

/// Extract `<name>` if `sql` is a plain `SELECT * FROM <name>[;]` query.
pub(crate) fn parse_select_star_target(sql: &str) -> Option<String> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let mut parts = trimmed.split_whitespace();
    if !parts.next()?.eq_ignore_ascii_case("SELECT") {
        return None;
    }
    if parts.next()? != "*" {
        return None;
    }
    if !parts.next()?.eq_ignore_ascii_case("FROM") {
        return None;
    }
    let raw_target = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let name = raw_target
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(raw_target);
    if name.is_empty() || name.contains('(') {
        return None;
    }
    Some(name.to_string())
}

/// If `sql` is `SELECT * FROM <streaming_mv>` for an existing streaming MV in
/// `(database_id, identity.tenant_id)`, authorize and return its live rows.
pub fn try_query_streaming_mv(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let name = parse_select_star_target(sql)?;
    let tenant_id = identity.tenant_id.as_u64();
    let mv_state = state.mv_registry.get_state(database_id, tenant_id, &name)?;

    let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
    if let Err(err) = authorize_collection(
        identity,
        database_id,
        &name,
        Permission::Read,
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)
    {
        return Some(Err(DdlError::new("42501", err.to_string())));
    }

    let results = match mv_state.read_results_with_status() {
        Ok(r) => r,
        Err(e) => {
            return Some(Err(DdlError::from_error_in_context(
                "read streaming materialized view",
                &crate::Error::from(e),
            )));
        }
    };

    let num_group_cols = mv_state.group_by_columns.len();
    let mut columns: Vec<String> =
        Vec::with_capacity(num_group_cols + mv_state.aggregates.len() + 1);
    columns.extend(mv_state.group_by_columns.iter().cloned());
    columns.extend(mv_state.aggregates.iter().map(|a| a.output_name.clone()));
    columns.push("finalized".to_string());

    let mut rows: Vec<Map<String, JsonValue>> = Vec::with_capacity(results.len());
    for (key_bytes, agg_vals, finalized) in results {
        let mut row = Map::new();
        let decoded_keys = decode_group_key(&key_bytes, num_group_cols);
        for (i, col) in mv_state.group_by_columns.iter().enumerate() {
            let v = decoded_keys
                .get(i)
                .and_then(|opt| opt.as_ref())
                .map(|s| JsonValue::String(s.clone()))
                .unwrap_or(JsonValue::Null);
            row.insert(col.clone(), v);
        }
        for (i, agg) in mv_state.aggregates.iter().enumerate() {
            let val = agg_vals
                .get(i)
                .map(|(_, v)| serde_json::to_value(v).unwrap_or(JsonValue::Null))
                .unwrap_or(JsonValue::Null);
            row.insert(agg.output_name.clone(), val);
        }
        row.insert("finalized".to_string(), JsonValue::Bool(finalized));
        rows.push(row);
    }

    Some(Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns, rows,
    ))]))
}

#[cfg(test)]
mod tests {
    use super::parse_select_star_target;

    #[test]
    fn parses_plain_select_star_from_mv() {
        assert_eq!(
            parse_select_star_target("SELECT * FROM mn_v"),
            Some("mn_v".to_string())
        );
        assert_eq!(
            parse_select_star_target("select * from \"mn_v\";"),
            Some("mn_v".to_string())
        );
        assert_eq!(
            parse_select_star_target("SELECT * FROM mn_v WHERE x = 1"),
            None
        );
        assert_eq!(parse_select_star_target("SELECT * FROM TOPK('s', 5)"), None);
    }
}
