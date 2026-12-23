// SPDX-License-Identifier: BUSL-1.1

//! The redaction policies, row-level security policies and permission trees
//! that name a column.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_overlay::{RowChange, resolve_rows};
use crate::control::planner::sql_plan_convert::convert::db_qualified;
use crate::control::security::permission_tree::event_handler::{
    EDGE_ROW_COLUMNS, GRANT_ROW_COLUMNS,
};
use crate::control::security::permission_tree::types::PermissionTreeDef;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

use super::guard::{ColumnChange, Dependent};
use super::names::{path_names_column, text_names_column, text_names_identifier};

/// The first policy or permission tree that names the column.
pub(super) fn dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    if let Some(found) = redaction_dependent(state, change)? {
        return Ok(Some(found));
    }
    if let Some(found) = rls_dependent(state, change)? {
        return Ok(Some(found));
    }
    permission_tree_dependent(state, change)
}

fn redaction_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let collection = db_qualified(change.database_id, &coll.name);
    let committed = state
        .credentials
        .catalog()
        .load_all_redaction_policies()
        .map_err(|e| DdlError::from_error(&e))?;
    let policies = resolve_rows(
        committed,
        |row| (row.tenant_id, row.collection.clone(), row.for_role.clone()),
        |entry| match entry {
            CatalogEntry::PutRedactionPolicy(row) => Some(RowChange::Put((**row).clone())),
            CatalogEntry::DeleteRedactionPolicy {
                tenant_id,
                collection,
                for_role,
            } => Some(RowChange::Delete((
                *tenant_id,
                collection.clone(),
                for_role.clone(),
            ))),
            _ => None,
        },
    );
    for stored in policies
        .iter()
        .filter(|row| row.tenant_id == change.tenant_id && row.collection == collection)
    {
        let policy = stored.to_runtime().map_err(|e| DdlError::from_error(&e))?;
        let named = policy.rules.iter().any(|rule| {
            path_names_column(&rule.field, column)
                || rule
                    .field
                    .rsplit_once('.')
                    .is_some_and(|(_, last)| last.eq_ignore_ascii_case(column))
        });
        if named {
            return Ok(Some(Dependent::new(
                format!(
                    "redaction policy '{}' for role '{}'",
                    policy.name, policy.for_role
                ),
                format!(
                    "run DROP REDACTION POLICY ON {} FOR ROLE {} first",
                    coll.name, policy.for_role
                ),
            )));
        }
    }
    Ok(None)
}

fn rls_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let collection = db_qualified(change.database_id, &coll.name);
    let committed = state
        .credentials
        .catalog()
        .load_all_rls_policies()
        .map_err(|e| DdlError::from_error(&e))?;
    let policies = resolve_rows(
        committed,
        |row| (row.tenant_id, row.collection.clone(), row.name.clone()),
        |entry| match entry {
            CatalogEntry::PutRlsPolicy(row) => Some(RowChange::Put((**row).clone())),
            CatalogEntry::DeleteRlsPolicy {
                tenant_id,
                collection,
                name,
            } => Some(RowChange::Delete((
                *tenant_id,
                collection.clone(),
                name.clone(),
            ))),
            _ => None,
        },
    );
    Ok(policies
        .iter()
        .find(|row| {
            row.tenant_id == change.tenant_id
                && row.collection == collection
                && text_names_column(&row.predicate_text, column)
        })
        .map(|row| {
            Dependent::new(
                format!("row-level security policy '{}'", row.name),
                format!("run DROP RLS POLICY {} ON {} first", row.name, coll.name),
            )
        }))
}

/// A tree reads its resource column and the edge columns of the collection it
/// governs, and the grant columns of its permission table.
fn permission_tree_dependent(
    state: &SharedState,
    change: &ColumnChange<'_>,
) -> Result<Option<Dependent>, DdlError> {
    let ColumnChange { coll, column, .. } = *change;
    let is_one_of = |columns: &[&str]| columns.iter().any(|c| c.eq_ignore_ascii_case(column));
    let collections = state
        .credentials
        .catalog()
        .load_collections_for_tenant(change.database_id, change.tenant_id)
        .map_err(|e| DdlError::from_error(&e))?;
    for governed in collections.iter().filter(|c| c.is_active) {
        let Some(raw) = governed.permission_tree_def.as_deref() else {
            continue;
        };
        let own = governed.name == coll.name;
        let named = match sonic_rs::from_str::<PermissionTreeDef>(raw) {
            Ok(def) => {
                (own && (path_names_column(&def.resource_column, column)
                    || is_one_of(&EDGE_ROW_COLUMNS)))
                    || (def.permission_table == coll.name && is_one_of(&GRANT_ROW_COLUMNS))
            }
            // A definition that does not decode holds every column it can.
            Err(_) => own || text_names_identifier(raw, &coll.name),
        };
        if named {
            return Ok(Some(Dependent::new(
                format!("the permission tree on '{}'", governed.name),
                format!(
                    "run ALTER COLLECTION {} DROP PERMISSION_TREE first",
                    governed.name
                ),
            )));
        }
    }
    Ok(None)
}
