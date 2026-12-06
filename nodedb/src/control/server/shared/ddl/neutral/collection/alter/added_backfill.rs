// SPDX-License-Identifier: BUSL-1.1

//! The value every stored row reads for a column `ALTER ... ADD COLUMN`
//! adds.
//!
//! The ALTER evaluates the column's DEFAULT once and stores the value on the
//! schema column as its backfill. Every reader of a row stored before the
//! column existed returns that one value, so a `DEFAULT now()` reads the
//! ALTER's instant in every old row. A DEFAULT that mints a value per row is
//! refused: one value cannot give each stored row its own.

use std::sync::Arc;

use nodedb_types::columnar::{ColumnBackfill, ColumnDef};

use crate::control::planner::catalog_adapter::OriginCatalog;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::column_default::{
    DeclaredColumn, evaluate_added_column_backfill,
};
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::support::err;

/// The DEFAULT of `column`, declared as `declared_type`, evaluated once for
/// the stored rows of `coll`. `None` when the column has no DEFAULT.
///
/// SQLSTATE `0A000` for a DEFAULT that mints a value per row, `23502` for a
/// NULL DEFAULT on a NOT NULL column. Every other refusal keeps the
/// SQLSTATE the `CREATE` gate gives it.
pub(super) fn evaluate_backfill(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    coll: &StoredCollection,
    column: &ColumnDef,
    declared_type: &str,
) -> Result<Option<nodedb_types::Value>, DdlError> {
    let Some(expr) = &column.default else {
        return Ok(None);
    };
    let catalog = OriginCatalog::new(
        Arc::clone(&state.credentials),
        state.array_catalog.clone(),
        coll.tenant_id,
        coll.database_id,
        Some(Arc::clone(&state.retention_policy_registry)),
    )
    .with_session_users(&identity.username, &identity.username);
    let value = evaluate_added_column_backfill(
        &DeclaredColumn {
            name: &column.name,
            declared_type,
            primary_key: false,
        },
        expr,
        &catalog,
    )?;
    if value == nodedb_types::Value::Null && !column.nullable {
        return Err(err(
            "23502",
            format!(
                "ALTER ADD COLUMN '{}': a NOT NULL column cannot take a NULL DEFAULT",
                column.name
            ),
        ));
    }
    Ok(Some(value))
}

/// `value` as the stored backfill of column `name` of `coll`. A NULL value
/// stores none: a column with no backfill reads NULL.
pub(super) fn encode_backfill(
    coll: &StoredCollection,
    name: &str,
    value: Option<&nodedb_types::Value>,
) -> Result<Option<ColumnBackfill>, DdlError> {
    value
        .filter(|value| **value != nodedb_types::Value::Null)
        .map(ColumnBackfill::from_value)
        .transpose()
        .map_err(|e| {
            DdlError::internal(format!(
                "ALTER ADD COLUMN '{name}': the DEFAULT of '{}' does not encode: {e}",
                coll.name
            ))
        })
}
