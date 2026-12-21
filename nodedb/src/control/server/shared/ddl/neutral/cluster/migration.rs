// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral migration DDL command: SHOW MIGRATIONS. It reads the
//! migration tracker `wire_cluster_handle` installs, which the rebalancer's
//! migration executor reports to.

use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

/// Columns of `show_migrations`.
pub(crate) const SHOW_MIGRATIONS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("vshard_id", DdlColType::Int8),
    ColumnSpec::new("phase", DdlColType::Text),
    ColumnSpec::new("elapsed_ms", DdlColType::Int8),
    ColumnSpec::new("active", DdlColType::Text),
];

/// SHOW MIGRATIONS — list active and recent migrations.
///
/// Superuser only.
pub fn show_migrations(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser {
        return Err(ddl_err(
            "42501",
            "permission denied: only superuser can view migrations",
        ));
    }

    let tracker = state.migration_tracker.as_ref().ok_or_else(|| {
        ddl_err(
            "XX000",
            "the migration tracker is not installed: this node's cluster is not wired",
        )
    })?;

    let snapshots = tracker.snapshot();

    let columns = ColumnSpec::names(SHOW_MIGRATIONS_COLUMNS);
    let column_types = ColumnSpec::types(SHOW_MIGRATIONS_COLUMNS);

    let mut rows = Vec::new();
    for s in &snapshots {
        let active_str = if s.is_active { "yes" } else { "no" };

        let mut row = Map::new();
        row.insert(
            "vshard_id".to_string(),
            JsonValue::String((s.vshard_id as i64).to_string()),
        );
        row.insert("phase".to_string(), JsonValue::String(s.phase.clone()));
        row.insert(
            "elapsed_ms".to_string(),
            JsonValue::String((s.elapsed_ms as i64).to_string()),
        );
        row.insert(
            "active".to_string(),
            JsonValue::String(active_str.to_string()),
        );
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        columns,
        column_types,
        rows,
    ))])
}

#[cfg(test)]
#[path = "migration_tests.rs"]
mod tests;
