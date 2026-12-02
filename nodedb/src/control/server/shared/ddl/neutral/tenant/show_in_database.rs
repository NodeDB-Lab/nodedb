// SPDX-License-Identifier: BUSL-1.1

//! Handlers for `SHOW TENANT QUOTA FOR <name> IN DATABASE <db>` and
//! `SHOW TENANT USAGE FOR <name> IN DATABASE <db>`.
//!
//! Both handlers use all-text schemas, so every column is
//! `DdlColType::Text` via [`super::support::text_rows`]. `require_tenant_admin`
//! is reused from `neutral::database::gate`, and `format_percent` from
//! `neutral::database::show_usage`.

use serde_json::{Map, Value as JsonValue};

use nodedb_types::QuotaRecord;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::TenantId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::database::gate::require_tenant_admin;
use super::super::database::show_usage::{UNMEASURED, format_percent};
use super::support::{ddl_err, text_rows};

/// Handle `SHOW TENANT QUOTA FOR <name> IN DATABASE <db>`.
///
/// Returns one row per quota dimension showing the stored limit.
pub fn handle_show_tenant_quota_in_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "show tenant quota")?;

    let (_db_id, _tenant_id, record) = resolve_tenant_quota(state, name, database)?;

    let columns = vec![
        "tenant".to_string(),
        "database".to_string(),
        "quota_name".to_string(),
        "limit".to_string(),
        "priority_class".to_string(),
        "cache_weight".to_string(),
        "maintenance_cpu_pct".to_string(),
    ];

    // Every ceiling the record carries, in the record's own order. A zero
    // renders as `unlimited`; the retention override renders `inherit` when
    // the tenant takes the system-wide default.
    let ceilings: &[(&str, u64)] = &[
        ("max_memory_bytes", record.max_memory_bytes),
        ("max_storage_bytes", record.max_storage_bytes),
        ("max_spill_bytes", record.max_spill_bytes),
        ("max_qps", record.max_qps as u64),
        ("max_connections", record.max_connections as u64),
        (
            "max_concurrent_requests",
            record.max_concurrent_requests as u64,
        ),
        ("max_vector_dim", record.max_vector_dim as u64),
        ("max_graph_depth", record.max_graph_depth as u64),
    ];
    let mut dims: Vec<(&str, String)> = ceilings
        .iter()
        .map(|&(name, limit)| {
            let rendered = if limit == 0 {
                "unlimited".to_string()
            } else {
                limit.to_string()
            };
            (name, rendered)
        })
        .collect();
    dims.push((
        "deactivated_collection_retention_days",
        match record.deactivated_collection_retention_days {
            Some(days) => days.to_string(),
            None => "inherit".to_string(),
        },
    ));

    let priority_str = format!("{:?}", record.priority_class).to_lowercase();

    let mut rows: Vec<Map<String, JsonValue>> = Vec::new();
    for (quota_name, limit_str) in dims {
        let mut row = Map::new();
        row.insert("tenant".to_string(), JsonValue::String(name.to_string()));
        row.insert(
            "database".to_string(),
            JsonValue::String(database.to_string()),
        );
        row.insert(
            "quota_name".to_string(),
            JsonValue::String(quota_name.to_string()),
        );
        row.insert("limit".to_string(), JsonValue::String(limit_str));
        row.insert(
            "priority_class".to_string(),
            JsonValue::String(priority_str.clone()),
        );
        row.insert(
            "cache_weight".to_string(),
            JsonValue::String(record.cache_weight.to_string()),
        );
        row.insert(
            "maintenance_cpu_pct".to_string(),
            JsonValue::String(record.maintenance_cpu_pct.to_string()),
        );
        rows.push(row);
    }

    Ok(text_rows(columns, rows))
}

/// Handle `SHOW TENANT USAGE FOR <name> IN DATABASE <db>`.
///
/// Returns quota dimensions with current-usage columns. `max_connections`
/// reads the admission registry, which holds one permit per connection admitted
/// to this tenant in this database. The memory, storage, and QPS gauges are not
/// yet emitted per tenant by any subsystem (memory governor, compaction, query
/// path), so they report `0` — the value such a gauge actually holds. When
/// those gauges land they wire in here without changing the column shape.
pub fn handle_show_tenant_usage_in_database(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    name: &str,
    database: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    require_tenant_admin(identity, "show tenant usage")?;

    let (db_id, tenant_id, record) = resolve_tenant_quota(state, name, database)?;

    let columns = vec![
        "tenant".to_string(),
        "database".to_string(),
        "quota_name".to_string(),
        "limit".to_string(),
        "current".to_string(),
        "percent_used".to_string(),
    ];

    // `None` means the tenant has no `max_connections` cap in this database, so
    // no per-tenant counter exists — rendered as `n/a`, never as a `0`, which
    // reads as "no connections are open".
    let cur_connections = state
        .admission_registry
        .tenant_live_connections(db_id, tenant_id)
        .map(u64::from);

    // Keeping the same `(limit, current)` shape as the database handler so
    // percent rendering stays uniform across both forms.
    let dims: &[(&str, u64, Option<u64>)] = &[
        ("max_memory_bytes", record.max_memory_bytes, Some(0)),
        ("max_storage_bytes", record.max_storage_bytes, Some(0)),
        (
            "max_spill_bytes",
            record.max_spill_bytes,
            Some(state.spill_quota.active_bytes(tenant_id)),
        ),
        ("max_qps", record.max_qps as u64, Some(0)),
        (
            "max_connections",
            record.max_connections as u64,
            cur_connections,
        ),
    ];

    let mut rows: Vec<Map<String, JsonValue>> = Vec::new();
    for &(quota_name, limit, current) in dims {
        let limit_str = if limit == 0 {
            "unlimited".to_string()
        } else {
            limit.to_string()
        };
        let (current_str, pct_str) = match current {
            Some(current) => (current.to_string(), format_percent(limit, current)),
            None => (UNMEASURED.to_string(), UNMEASURED.to_string()),
        };
        let mut row = Map::new();
        row.insert("tenant".to_string(), JsonValue::String(name.to_string()));
        row.insert(
            "database".to_string(),
            JsonValue::String(database.to_string()),
        );
        row.insert(
            "quota_name".to_string(),
            JsonValue::String(quota_name.to_string()),
        );
        row.insert("limit".to_string(), JsonValue::String(limit_str));
        row.insert("current".to_string(), JsonValue::String(current_str));
        row.insert("percent_used".to_string(), JsonValue::String(pct_str));
        rows.push(row);
    }

    Ok(text_rows(columns, rows))
}

// ── shared helpers ────────────────────────────────────────────────────────────

/// Resolve tenant name + database name to IDs and load the tenant's quota record.
/// Returns `(db_id, tenant_id, record)`.
fn resolve_tenant_quota(
    state: &SharedState,
    name: &str,
    database: &str,
) -> Result<(nodedb_types::DatabaseId, TenantId, QuotaRecord), DdlError> {
    let catalog = state.credentials.catalog();

    let db_id = catalog
        .get_database_id_by_name(database)
        .map_err(|e| DdlError::from_error_in_context("catalog lookup failed", &e))?
        .ok_or_else(|| ddl_err("3D000", format!("database '{database}' does not exist")))?;

    let tenants = catalog
        .load_all_tenants()
        .map_err(|e| DdlError::from_error_in_context("tenant load failed", &e))?;
    let tenant_id = tenants
        .iter()
        .find(|t| t.name == name)
        .map(|t| TenantId::new(t.tenant_id))
        .ok_or_else(|| ddl_err("42704", format!("tenant '{name}' does not exist")))?;

    let record = catalog
        .get_tenant_quota(db_id, tenant_id)
        .map_err(|e| DdlError::from_error_in_context("quota read failed", &e))?
        .unwrap_or(QuotaRecord::DEFAULT);

    Ok((db_id, tenant_id, record))
}
