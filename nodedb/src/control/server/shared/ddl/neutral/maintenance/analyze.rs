// SPDX-License-Identifier: BUSL-1.1

//! `ANALYZE [collection [(col1, col2)]]` — collect column statistics.
//!
//! Dispatches a scan query to the Data Plane, collects all rows as JSON,
//! then passes them to `stats_collector` which uses SIMD kernels for
//! min/max computation. Results stored in the system catalog for
//! DataFusion cost-based optimization.

use nodedb_types::DatabaseId;
use nodedb_types::error::sqlstate;

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::column_stats::StoredColumnStats;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRow;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::state::SharedState;
use crate::types::TraceId;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

/// Handle `ANALYZE [collection [(col1, col2)]]`.
///
/// With no collection it analyzes every active collection of the identity's
/// tenant in the session database, in name order.
pub async fn handle_analyze(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    match parse_target(sql)? {
        Some((collection, columns)) => {
            analyze_named(state, identity, database_id, &collection, columns).await?;
        }
        None => analyze_all(state, identity, database_id).await?,
    }
    Ok(vec![DdlResult::Status {
        command: "ANALYZE".to_string(),
        rows_affected: None,
    }])
}

/// Analyze every active collection the identity can read.
///
/// A collection dropped after the list is read, and one the identity cannot
/// read, are skipped with a warning. When every collection refuses access,
/// the first refusal is the answer. Any other error stops the run, and the
/// statistics stored before it stay.
async fn analyze_all(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<(), DdlError> {
    let mut names: Vec<String> = state
        .credentials
        .catalog()
        .load_collections_for_tenant(database_id, identity.tenant_id.as_u64())
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?
        .into_iter()
        .filter(|collection| collection.is_active)
        .map(|collection| collection.name)
        .collect();
    names.sort();

    let mut analyzed = 0usize;
    let mut first_refusal = None;
    for name in names {
        match analyze_named(state, identity, database_id, &name, Vec::new()).await {
            Ok(()) => analyzed += 1,
            Err(error) if error.sqlstate == sqlstate::UNDEFINED_TABLE => {
                tracing::warn!(collection = %name, "ANALYZE skips a dropped collection");
            }
            Err(error) if error.sqlstate == sqlstate::INSUFFICIENT_PRIVILEGE => {
                tracing::warn!(
                    collection = %name,
                    message = %error.message,
                    "ANALYZE skips a collection the user cannot read"
                );
                first_refusal.get_or_insert(error);
            }
            Err(error) => return Err(error.in_context(&format!("ANALYZE of \"{name}\""))),
        }
    }
    match first_refusal {
        Some(refusal) if analyzed == 0 => Err(refusal),
        _ => Ok(()),
    }
}

/// Analyze one collection by its stored name. An empty `specific_columns`
/// takes every declared column.
///
/// Scans the collection via the Data Plane, computes per-column statistics
/// using SIMD-accelerated kernels, and replicates them as one catalog entry.
///
/// The scan reaches every vShard leader, so the numbers describe the whole
/// collection. The planner runs on whichever node received the query. The
/// rows go through the metadata raft group, so every node costs alike.
pub(super) async fn analyze_named(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    collection: &str,
    specific_columns: Vec<String>,
) -> Result<(), DdlError> {
    let tenant_id = identity.tenant_id.as_u64();
    let coll = state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id, collection)
        .map_err(|e| DdlError::from_error_in_context("catalog error", &e))?
        .ok_or_else(|| {
            ddl_err(
                sqlstate::UNDEFINED_TABLE,
                format!("collection \"{collection}\" does not exist"),
            )
        })?;

    let columns_to_analyze: Vec<String> = if specific_columns.is_empty() {
        coll.fields.iter().map(|(name, _)| name.clone()).collect()
    } else {
        specific_columns
    };

    // Dispatch a scan to the Data Plane to collect all rows.
    let scan_sql = format!("SELECT * FROM {}", ::nodedb_types::quote_ident(collection));
    let (tasks, _output_schema, _lease_scope) =
        crate::control::server::shared::ddl::neutral::planning::plan_authorized_sql(
            state,
            identity,
            &scan_sql,
            database_id,
        )
        .await?;
    let mut rows: Vec<ShapedRow> = Vec::new();
    for task in tasks {
        let row_context = crate::bridge::envelope::describe_row_context(&task.plan);
        let emitter =
            crate::control::security::audit::ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
        let resp = crate::control::server::shared::clone_write::intercept_authorize_and_dispatch(
            crate::control::server::shared::clone_write::InterceptAndAuthorizeParams {
                state,
                task,
                identity,
                tenant_id: identity.tenant_id,
                permissions: &state.permissions,
                roles: &state.roles,
                emitter: &emitter,
            },
            TraceId::ZERO,
        )
        .await
        .map_err(|error| DdlError::from_error_in_context("ANALYZE scan failed", &error))?;
        if !resp.payload.is_empty() {
            push_scan_rows(&resp.payload, row_context, &mut rows)?;
        }
    }

    let now = now_ms();

    // One vector carries every column, so a planner reads the whole set or
    // none of it.
    let stats_rows: Vec<StoredColumnStats> = if !columns_to_analyze.is_empty() && !rows.is_empty() {
        // Use stats_collector to compute real statistics via SIMD kernels.
        super::stats_collector::collect_stats_from_rows(
            database_id.as_u64(),
            tenant_id,
            collection,
            &columns_to_analyze,
            &rows,
            now,
        )
    } else {
        // No rows or no fields — store metadata-only stats. An empty column
        // list still records the collection's row count under `*`.
        let metadata_columns: Vec<String> = if columns_to_analyze.is_empty() {
            vec!["*".to_string()]
        } else {
            columns_to_analyze.clone()
        };
        metadata_columns
            .into_iter()
            .map(|column| StoredColumnStats {
                database_id: database_id.as_u64(),
                tenant_id,
                collection: collection.to_string(),
                column,
                row_count: rows.len() as u64,
                null_count: 0,
                distinct_count: 0,
                min_value: None,
                max_value: None,
                avg_value_len: None,
                analyzed_at: now,
            })
            .collect()
    };

    let entry = CatalogEntry::PutColumnStats(Box::new(stats_rows));
    super::super::replicate::propose_and_apply_async(state, &entry).await?;

    state
        .dml_counter
        .reset(database_id.as_u64(), tenant_id, collection);

    tracing::info!(
        %collection,
        columns = columns_to_analyze.len(),
        rows_scanned = rows.len(),
        "ANALYZE completed"
    );
    Ok(())
}

/// Decode one task's scan payload into typed rows, unwrapping scan
/// envelopes under the row shape `context` its plan produces. A payload that
/// does not decode fails the ANALYZE.
fn push_scan_rows(
    payload: &[u8],
    context: crate::data::executor::response_codec::RowContext,
    rows: &mut Vec<ShapedRow>,
) -> Result<(), DdlError> {
    let decoded = crate::data::executor::response_codec::decode_row_payload_value(payload, context)
        .map_err(|e| DdlError::from_error_in_context("ANALYZE scan rows do not decode", &e))?;
    crate::control::server::response_shape::project::push_row_bodies(decoded, context, rows);
    Ok(())
}

/// Read the target of an ANALYZE statement: `None` for the bare form, else
/// the collection and its column list, which is empty when absent.
///
/// An empty column entry carries no column, so it drops before the identifier
/// check.
fn parse_target(sql: &str) -> Result<Option<(String, Vec<String>)>, DdlError> {
    let statement = sql
        .trim()
        .trim_end_matches(|c: char| c == ';' || c.is_whitespace());
    let target = statement
        .split_once(char::is_whitespace)
        .map_or("", |(_keyword, rest)| rest.trim());
    if target.is_empty() {
        return Ok(None);
    }

    let mut quoted = false;
    let open = target.find(|c: char| {
        if c == '"' {
            quoted = !quoted;
        }
        c == '(' && !quoted
    });
    let Some((name, list)) = open.and_then(|at| target.split_at_checked(at)) else {
        return Ok(Some((parse_ident_token(target)?, Vec::new())));
    };
    let name = name.trim();
    if name.is_empty() {
        return Err(ddl_err(
            sqlstate::SYNTAX_ERROR,
            format!("ANALYZE {list}: name the collection before its column list"),
        ));
    }
    let columns = list
        .strip_prefix('(')
        .and_then(|inner| inner.strip_suffix(')'))
        .ok_or_else(|| {
            ddl_err(
                sqlstate::SYNTAX_ERROR,
                format!("malformed column list {list} in ANALYZE: write (col1, col2)"),
            )
        })?
        .split(',')
        .map(str::trim)
        .filter(|token| !token.is_empty())
        .map(parse_ident_token)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Some((parse_ident_token(name)?, columns)))
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
#[path = "analyze_tests.rs"]
mod tests;
