// SPDX-License-Identifier: BUSL-1.1

//! The check every route runs before it proposes a module: create, aggregate
//! create, upload and a changed memory limit.

use super::config::{MAX_TABLE_ELEMENTS, MAX_TABLES};
use super::runtime::WasmRuntime;
use super::{types, wit};
use crate::control::security::catalog::StoredFunction;
use crate::control::security::catalog::function_types::FunctionLanguage;

/// Bytes of one linear memory page.
const PAGE_BYTES: u64 = 65_536;

/// The declared shape and limit a module must fit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ModuleContract {
    pub function: String,
    pub parameter_types: Vec<String>,
    pub return_type: String,
    pub aggregate: bool,
    pub memory_bytes: usize,
}

impl ModuleContract {
    fn of(function: &StoredFunction) -> Self {
        Self {
            function: function.name.clone(),
            parameter_types: function
                .parameters
                .iter()
                .map(|p| p.data_type.clone())
                .collect(),
            return_type: function.return_type.clone(),
            aggregate: function.is_wasm_aggregate(),
            memory_bytes: function.wasm_memory,
        }
    }
}

/// Whether a module checked for `checked` also fits `row`: both are WASM
/// functions with one declaration and one memory limit.
pub fn same_contract(row: &StoredFunction, checked: &StoredFunction) -> bool {
    row.language == FunctionLanguage::Wasm
        && checked.language == FunctionLanguage::Wasm
        && ModuleContract::of(row) == ModuleContract::of(checked)
}

/// Compile the module `function` carries and check it against the declaration.
/// Compiling is slow, so it runs on a blocking worker and keeps no compiled
/// code.
pub async fn check_function(function: &StoredFunction) -> crate::Result<()> {
    let contract = ModuleContract::of(function);
    let module = function
        .wasm_module
        .clone()
        .ok_or_else(|| crate::Error::Internal {
            detail: format!("WASM function '{}' carries no module", function.name),
        })?;
    tokio::task::spawn_blocking(move || check_module_blocking(&module, &contract))
        .await
        .map_err(|e| crate::Error::Internal {
            detail: format!("WASM validation task failed: {e}"),
        })?
}

fn check_module_blocking(wasm_bytes: &[u8], contract: &ModuleContract) -> crate::Result<()> {
    let module = WasmRuntime::shared()?.compile(wasm_bytes)?;
    check_instantiable(&module, contract.memory_bytes)?;
    let parameters: Vec<&str> = contract
        .parameter_types
        .iter()
        .map(String::as_str)
        .collect();
    if contract.aggregate {
        return wit::validate_aggregate_signatures(&module, &parameters, &contract.return_type);
    }
    let export = wit::resolve_scalar_export(&module, &contract.function)?;
    types::validate_signature(&module, &export, &parameters, &contract.return_type)
}

/// Refuse a module no call can instantiate: an instance gets no imports, at
/// most `memory_bytes` of memory and a bounded set of tables.
fn check_instantiable(module: &wasmtime::Module, memory_bytes: usize) -> crate::Result<()> {
    let refused = |detail: String| Err(crate::Error::BadRequest { detail });
    if let Some(import) = module.imports().next() {
        return refused(format!(
            "WASM module imports '{}.{}', but a function gets no imports",
            import.module(),
            import.name()
        ));
    }
    let needs = module.resources_required();
    let initial = needs
        .max_initial_memory_size
        .unwrap_or(0)
        .saturating_mul(PAGE_BYTES);
    if initial > memory_bytes as u64 {
        return refused(format!(
            "WASM module starts with {initial} bytes of memory, over the function's MEMORY limit \
             of {memory_bytes} bytes"
        ));
    }
    let elements = needs.max_initial_table_size.unwrap_or(0);
    if needs.num_tables > MAX_TABLES || elements > MAX_TABLE_ELEMENTS {
        return refused(format!(
            "WASM module has {} tables of up to {elements} elements, over the limit of \
             {MAX_TABLES} tables of {MAX_TABLE_ELEMENTS} elements",
            needs.num_tables
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
