// SPDX-License-Identifier: BUSL-1.1

//! Scope introspection: `SHOW SCOPES` / `SHOW SCOPE '<name>'`.

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};

/// Columns of `show_scopes`.
pub(crate) const SHOW_SCOPE_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("permission", DdlColType::Text),
    ColumnSpec::new("collection", DdlColType::Text),
];

/// Columns of `SHOW SCOPES`, the list of every scope definition.
pub(crate) const SHOW_SCOPES_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("name", DdlColType::Text),
    ColumnSpec::new("grants", DdlColType::Text),
    ColumnSpec::new("includes", DdlColType::Text),
    ColumnSpec::new("created_by", DdlColType::Text),
];

/// Whether `parts` (the statement split on whitespace) names one scope to
/// resolve, `SHOW SCOPE '<name>'`, and not the list of every scope.
pub(crate) fn names_one_scope(parts: &[&str]) -> bool {
    parts.len() >= 3
        && parts[1].eq_ignore_ascii_case("SCOPE")
        && !parts[2].eq_ignore_ascii_case("GRANTS")
}

/// SHOW SCOPES / SHOW SCOPE '<name>' / SHOW SCOPES FOR <type> '<id>'
pub fn show_scopes(
    state: &SharedState,
    _identity: &AuthenticatedIdentity,
    parts: &[&str],
) -> Result<Vec<DdlResult>, DdlError> {
    // SHOW SCOPE '<name>' — resolve a single scope.
    if names_one_scope(parts) {
        let name = parts[2].trim_matches('\'');
        let resolved = state.scope_defs.resolve(name);
        let columns = ColumnSpec::names(SHOW_SCOPE_COLUMNS);
        let rows: Vec<_> = resolved
            .iter()
            .map(|(perm, coll)| {
                let mut row = Map::new();
                row.insert("permission".to_string(), JsonValue::String(perm.clone()));
                row.insert("collection".to_string(), JsonValue::String(coll.clone()));
                row
            })
            .collect();
        return Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))]);
    }

    // SHOW SCOPES — list all scope definitions.
    let scopes = state.scope_defs.list();
    let columns = ColumnSpec::names(SHOW_SCOPES_COLUMNS);

    let rows: Vec<_> = scopes
        .iter()
        .map(|s| {
            let grants_str: Vec<String> = s
                .grants
                .iter()
                .map(|(p, c)| format!("{p} ON {c}"))
                .collect();
            let mut row = Map::new();
            row.insert("name".to_string(), JsonValue::String(s.name.clone()));
            row.insert(
                "grants".to_string(),
                JsonValue::String(grants_str.join(", ")),
            );
            row.insert(
                "includes".to_string(),
                JsonValue::String(s.includes.join(", ")),
            );
            row.insert(
                "created_by".to_string(),
                JsonValue::String(s.created_by.clone()),
            );
            row
        })
        .collect();

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
