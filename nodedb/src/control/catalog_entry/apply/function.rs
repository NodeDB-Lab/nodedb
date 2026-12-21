// SPDX-License-Identifier: BUSL-1.1

//! Apply Function catalog entries to `SystemCatalog` redb.

use crate::control::planner::wasm::{self, WasmConfig};
use crate::control::security::catalog::SystemCatalog;
use crate::control::security::catalog::auth_types::object_type;
use crate::control::security::catalog::function_types::{FunctionLanguage, StoredFunction};

/// Apply a function definition and its transient WASM module payload.
///
/// A malformed or incomplete WASM proposal is a replicated-state violation:
/// panic before installing metadata so a node cannot advertise a function
/// whose module it cannot execute.
pub fn put(stored: &StoredFunction, catalog: &SystemCatalog) -> crate::Result<()> {
    // Validation and local-payload recovery complete before the write
    // transaction starts. The transaction then commits metadata, module
    // installation, and old-module cleanup together.
    let module = validate_module(stored, catalog);
    catalog
        .put_function_with_wasm_module(stored, module.as_deref())
        .unwrap_or_else(|error| panic!("atomic function/WASM catalog put failed: {error}"));

    super::owner::put_parent_owner(
        object_type::FUNCTION,
        stored.database_id.as_u64(),
        stored.tenant_id,
        &stored.name,
        &stored.owner,
        catalog,
    )
}

pub fn delete(
    database_id: nodedb_types::DatabaseId,
    tenant_id: u64,
    name: &str,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    catalog
        .delete_function_with_unreferenced_wasm(database_id, tenant_id, name)
        .unwrap_or_else(|error| panic!("atomic function/WASM catalog delete failed: {error}"));

    super::owner::delete_parent_owner(
        object_type::FUNCTION,
        database_id.as_u64(),
        tenant_id,
        name,
        catalog,
    )
}

fn validate_module(stored: &StoredFunction, catalog: &SystemCatalog) -> Option<Vec<u8>> {
    if stored.language == FunctionLanguage::Sql {
        assert!(
            stored.wasm_module.is_none(),
            "SQL function proposals must not carry a WASM module"
        );
        return None;
    }

    let hash = stored
        .wasm_hash
        .as_deref()
        .unwrap_or_else(|| panic!("WASM function proposal is missing wasm_hash"));
    let max_size = WasmConfig::default().max_binary_size;
    let bytes = match stored.wasm_module.as_deref() {
        Some(bytes) => bytes.to_vec(),
        None => wasm::store::load_verified_wasm_binary(catalog, hash, max_size).unwrap_or_else(
            |error| panic!("WASM function proposal lacks a valid local module: {error}"),
        ),
    };
    let computed_hash = wasm::store::validate_wasm_binary(&bytes, max_size)
        .unwrap_or_else(|error| panic!("invalid replicated WASM module: {error}"));
    assert_eq!(
        computed_hash.as_str(),
        hash,
        "replicated WASM module hash does not match wasm_hash"
    );
    Some(bytes)
}

#[cfg(test)]
#[path = "function_tests.rs"]
mod tests;
