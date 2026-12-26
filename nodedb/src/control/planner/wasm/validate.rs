// SPDX-License-Identifier: BUSL-1.1

//! The check every route runs before it proposes a module: create, aggregate
//! create and upload.

use super::runtime::WasmRuntime;
use super::{types, wit};

/// The declared shape a module must match.
#[derive(Debug, Clone)]
pub struct ModuleContract {
    pub function: String,
    pub parameter_types: Vec<String>,
    pub return_type: String,
    pub aggregate: bool,
}

/// Compile `wasm_bytes` and check its exports and signatures. Compiling is
/// slow, so it runs on a blocking worker and keeps no compiled code.
pub async fn check_module(wasm_bytes: Vec<u8>, contract: ModuleContract) -> crate::Result<()> {
    tokio::task::spawn_blocking(move || check_module_blocking(&wasm_bytes, &contract))
        .await
        .map_err(|e| crate::Error::Internal {
            detail: format!("WASM validation task failed: {e}"),
        })?
}

pub(crate) fn check_module_blocking(
    wasm_bytes: &[u8],
    contract: &ModuleContract,
) -> crate::Result<()> {
    let module = WasmRuntime::shared()?.compile(wasm_bytes)?;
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

#[cfg(test)]
#[path = "validate_tests.rs"]
mod tests;
