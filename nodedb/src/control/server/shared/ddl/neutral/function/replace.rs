// SPDX-License-Identifier: BUSL-1.1

//! What a `CREATE [OR REPLACE] FUNCTION` finds under its name.

use nodedb_types::error::sqlstate;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::{FunctionLanguage, StoredFunction, SystemCatalog};
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::DdlError;
use super::super::create_propose::{Created, propose_if_free};

/// The function a statement creates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FunctionKind {
    Sql,
    WasmScalar,
    WasmAggregate,
}

impl FunctionKind {
    fn of(function: &StoredFunction) -> Self {
        match function.language {
            FunctionLanguage::Sql => Self::Sql,
            FunctionLanguage::Wasm if function.is_wasm_aggregate() => Self::WasmAggregate,
            FunctionLanguage::Wasm => Self::WasmScalar,
        }
    }

    fn is_aggregate(self) -> bool {
        self == Self::WasmAggregate
    }
}

/// The name a statement creates a function under.
#[derive(Debug, Clone, Copy)]
pub(super) struct FunctionName<'a> {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub name: &'a str,
}

/// Refuse a create whose name is taken, or whose replacement breaks what uses
/// the function:
///
/// - `42723`: the name is taken and the statement has no `OR REPLACE`.
/// - `42809`: a scalar function and an aggregate do not replace each other.
/// - `2BP01`: a definition calls the SQL function a WASM one replaces. The
///   planner resolves only SQL functions.
pub(super) fn check_create(
    catalog: &SystemCatalog,
    target: FunctionName<'_>,
    kind: FunctionKind,
    or_replace: bool,
) -> Result<(), DdlError> {
    create_refusal(catalog, target, kind, or_replace)?.map_or(Ok(()), Err)
}

/// The refusal [`check_create`] answers with, or `None`. An error is a failed
/// catalog read.
fn create_refusal(
    catalog: &SystemCatalog,
    target: FunctionName<'_>,
    kind: FunctionKind,
    or_replace: bool,
) -> Result<Option<DdlError>, DdlError> {
    let name = target.name;
    let Some(existing) = catalog
        .get_function_in_database(target.database_id, target.tenant_id, name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
    else {
        return Ok(None);
    };
    if !or_replace {
        return Ok(Some(function_taken(name)));
    }
    let held = FunctionKind::of(&existing);
    if held.is_aggregate() != kind.is_aggregate() {
        let held = if held.is_aggregate() {
            "an aggregate"
        } else {
            "a scalar function"
        };
        return Ok(Some(DdlError::new(
            sqlstate::WRONG_OBJECT_TYPE,
            format!("cannot change the kind of function '{name}': it is {held}; drop it first"),
        )));
    }
    if held == FunctionKind::Sql && kind != FunctionKind::Sql {
        return dependents_refusal(catalog, target, "replace SQL");
    }
    Ok(None)
}

fn function_taken(name: &str) -> DdlError {
    DdlError::new("42723", format!("function '{name}' already exists"))
}

/// Propose a created function, with [`check_create`] repeated under the DDL
/// preparation lock. Another statement can take or change the name while this
/// one compiles its body. Inside a transaction COMMIT repeats the check too.
pub(super) async fn propose_created(
    state: &SharedState,
    stored: &StoredFunction,
    or_replace: bool,
) -> Result<(), DdlError> {
    let (database_id, tenant_id) = (stored.database_id, stored.tenant_id);
    let kind = FunctionKind::of(stored);
    let refusal = {
        let name = stored.name.clone();
        move |state: &SharedState| {
            let target = FunctionName {
                database_id,
                tenant_id,
                name: &name,
            };
            create_refusal(state.credentials.catalog(), target, kind, or_replace)
        }
    };
    let name = stored.name.as_str();
    let mut guard = CreateGuard::new("function", name, {
        let refusal = refusal.clone();
        move |state| Ok(refusal(state)?.is_some())
    });
    if or_replace {
        guard = guard.refusing_with(
            sqlstate::SERIALIZATION_FAILURE,
            format!("another transaction changed function '{name}'; retry the transaction"),
        );
    }
    let entry = CatalogEntry::PutFunction(Box::new(stored.clone()));
    match propose_if_free(state, entry, guard).await? {
        Created::Proposed(_) => Ok(()),
        // The guard says only that the create is refused. Read the reason.
        Created::Taken => Err(refusal(state)?.unwrap_or_else(|| {
            DdlError::new(
                sqlstate::SERIALIZATION_FAILURE,
                format!("function '{name}' changed while this statement ran; run it again"),
            )
        })),
    }
}

/// The `2BP01` refusal to `action` a function another definition calls, or
/// `None` when nothing calls it.
pub(super) fn dependents_refusal(
    catalog: &SystemCatalog,
    target: FunctionName<'_>,
    action: &str,
) -> Result<Option<DdlError>, DdlError> {
    let name = target.name;
    let dependents = catalog
        .find_dependents(target.database_id, target.tenant_id, "function", name)
        .map_err(|e| DdlError::from_error_in_context("dependency check", &e))?;
    if dependents.is_empty() {
        return Ok(None);
    }
    let list: Vec<String> = dependents
        .iter()
        .map(|(kind, dependent)| format!("{kind} '{dependent}'"))
        .collect();
    Ok(Some(DdlError::new(
        sqlstate::DEPENDENT_OBJECTS_STILL_EXIST,
        format!(
            "cannot {action} function '{name}': depended on by {}",
            list.join(", ")
        ),
    )))
}

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
