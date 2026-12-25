// SPDX-License-Identifier: BUSL-1.1

//! What a `CREATE [OR REPLACE] FUNCTION` finds under its name.

use nodedb_types::error::sqlstate;

use crate::control::security::catalog::{FunctionLanguage, StoredFunction, SystemCatalog};
use crate::types::DatabaseId;

use super::super::super::result::DdlError;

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
    let name = target.name;
    let Some(existing) = catalog
        .get_function_in_database(target.database_id, target.tenant_id, name)
        .map_err(|e| DdlError::from_error_in_context("catalog read", &e))?
    else {
        return Ok(());
    };
    if !or_replace {
        return Err(DdlError::new(
            "42723",
            format!("function '{name}' already exists"),
        ));
    }
    let held = FunctionKind::of(&existing);
    if held.is_aggregate() != kind.is_aggregate() {
        let held = if held.is_aggregate() {
            "an aggregate"
        } else {
            "a scalar function"
        };
        return Err(DdlError::new(
            sqlstate::WRONG_OBJECT_TYPE,
            format!("cannot change the kind of function '{name}': it is {held}; drop it first"),
        ));
    }
    if held == FunctionKind::Sql && kind != FunctionKind::Sql {
        refuse_dependents(catalog, target, "replace SQL")?;
    }
    Ok(())
}

/// Refuse to `action` a function another definition calls, with `2BP01`.
pub(super) fn refuse_dependents(
    catalog: &SystemCatalog,
    target: FunctionName<'_>,
    action: &str,
) -> Result<(), DdlError> {
    let name = target.name;
    let dependents = catalog
        .find_dependents(target.database_id, target.tenant_id, "function", name)
        .map_err(|e| DdlError::from_error_in_context("dependency check", &e))?;
    if dependents.is_empty() {
        return Ok(());
    }
    let list: Vec<String> = dependents
        .iter()
        .map(|(kind, dependent)| format!("{kind} '{dependent}'"))
        .collect();
    Err(DdlError::new(
        sqlstate::DEPENDENT_OBJECTS_STILL_EXIST,
        format!(
            "cannot {action} function '{name}': depended on by {}",
            list.join(", ")
        ),
    ))
}

#[cfg(test)]
#[path = "replace_tests.rs"]
mod tests;
