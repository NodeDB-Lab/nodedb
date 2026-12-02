// SPDX-License-Identifier: BUSL-1.1

//! `SHOW PROCEDURES` DDL handler.
//!
//! The catalog read and per-row parameter formatting run here. The result is
//! a protocol-neutral [`DdlResult::Rows`] with five text columns.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};

/// Columns of `show_procedures`.
pub(crate) const SHOW_PROCEDURES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("parameters", DdlColType::Text),
    ColumnSpec::new("max_iterations", DdlColType::Text),
    ColumnSpec::new("timeout_secs", DdlColType::Text),
    ColumnSpec::new("owner", DdlColType::Text),
];

/// Handle `SHOW PROCEDURES`
///
/// Returns a result set with columns: name, parameters, max_iterations,
/// timeout_secs, owner.
pub fn show_procedures(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id.as_u64();

    let columns = ColumnSpec::names(SHOW_PROCEDURES_COLUMNS);

    let mut rows: Vec<Map<String, JsonValue>> = Vec::new();
    let catalog = state.credentials.catalog();
    if let Ok(procs) = catalog.load_procedures_in_database(database_id, tenant_id) {
        for p in &procs {
            let params_str = p
                .parameters
                .iter()
                .map(|param| {
                    format!(
                        "{} {} {}",
                        param.direction.as_str(),
                        param.name,
                        param.data_type
                    )
                })
                .collect::<Vec<_>>()
                .join(", ");

            let mut row = Map::new();
            row.insert("name".to_string(), JsonValue::String(p.name.clone()));
            row.insert("parameters".to_string(), JsonValue::String(params_str));
            row.insert(
                "max_iterations".to_string(),
                JsonValue::String(p.max_iterations.to_string()),
            );
            row.insert(
                "timeout_secs".to_string(),
                JsonValue::String(p.timeout_secs.to_string()),
            );
            row.insert("owner".to_string(), JsonValue::String(p.owner.clone()));
            rows.push(row);
        }
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
