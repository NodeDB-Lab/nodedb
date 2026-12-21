// SPDX-License-Identifier: BUSL-1.1

//! `SHOW STORAGE FOR collection` and `SHOW COMPACTION STATUS` handlers.
//!
//! Both result sets are all-text columns, so the protocol-neutral
//! [`ShapedRows`] carries `DdlColType::Text` per column and each cell as its
//! `String` form.

use std::sync::Arc;

use nodedb_types::DatabaseId;

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::audit::{ArcAuditEmitter, NoopAuditEmitter};
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

/// Columns of `handle_show_storage`.
pub(crate) const SHOW_STORAGE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("columns", DdlColType::Text),
    ColumnSpec::new("row_count", DdlColType::Text),
    ColumnSpec::new("last_analyzed", DdlColType::Text),
];

/// Handle `SHOW STORAGE FOR collection`.
pub fn handle_show_storage(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    parts: &[&str],
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    // SHOW STORAGE FOR collection
    let collection = parse_ident_token(
        parts
            .get(3)
            .ok_or_else(|| ddl_err("42601", "syntax: SHOW STORAGE FOR <collection>"))?,
    )?;
    authorize_storage_read(state, identity, database_id, &collection)?;

    let tenant_id = identity.tenant_id.as_u64();

    // Verify collection exists.
    if state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, &collection)
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?
        .is_none()
    {
        return Err(ddl_err(
            "42P01",
            format!("collection \"{collection}\" does not exist"),
        ));
    }

    // Load column stats if available (from last ANALYZE).
    let stats = state
        .credentials
        .catalog()
        .load_column_stats(database_id.as_u64(), tenant_id, &collection)
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?;

    let columns = ColumnSpec::names(SHOW_STORAGE_COLUMNS);

    let row_count = stats.first().map_or(0, |s| s.row_count);
    let last_analyzed = stats
        .first()
        .map(|s| {
            if s.analyzed_at > 0 {
                format!("{}ms ago", now_ms().saturating_sub(s.analyzed_at))
            } else {
                "never".to_string()
            }
        })
        .unwrap_or_else(|| "never".to_string());

    let mut row = Map::new();
    row.insert(
        "collection".to_string(),
        JsonValue::String(collection.clone()),
    );
    row.insert(
        "columns".to_string(),
        JsonValue::String(stats.len().to_string()),
    );
    row.insert(
        "row_count".to_string(),
        JsonValue::String(row_count.to_string()),
    );
    row.insert(
        "last_analyzed".to_string(),
        JsonValue::String(last_analyzed),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

/// Columns of `handle_show_compaction_status`.
pub(crate) const SHOW_COMPACTION_STATUS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("status", DdlColType::Text),
    ColumnSpec::new("pending_jobs", DdlColType::Text),
    ColumnSpec::new("compaction_debt", DdlColType::Text),
];

/// Handle `SHOW COMPACTION STATUS`.
pub fn handle_show_compaction_status(
    _state: &SharedState,
    _identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    let columns = ColumnSpec::names(SHOW_COMPACTION_STATUS_COLUMNS);

    // Compaction runs automatically in the Data Plane. We report the current
    // state as "idle" — detailed stats require Data Plane query support.
    let mut row = Map::new();
    row.insert("status".to_string(), JsonValue::String("idle".to_string()));
    row.insert(
        "pending_jobs".to_string(),
        JsonValue::String("0".to_string()),
    );
    row.insert(
        "compaction_debt".to_string(),
        JsonValue::String("0".to_string()),
    );

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(
        columns,
        vec![row],
    ))])
}

/// Require `Permission::Read` or `Permission::Monitor` on `collection` before
/// revealing collection existence or reading storage metadata.
fn authorize_storage_read(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
) -> Result<(), DdlError> {
    if authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Read,
        &state.permissions,
        &state.roles,
        &NoopAuditEmitter,
    )
    .is_ok()
    {
        return Ok(());
    }
    let audit = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Monitor,
        &state.permissions,
        &state.roles,
        &audit,
    )
    .map_err(|error| ddl_err("42501", format!("permission denied: {}", error.resource())))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
#[path = "storage_info_tests.rs"]
mod tests;
