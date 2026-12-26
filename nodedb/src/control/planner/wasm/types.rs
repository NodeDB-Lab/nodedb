// SPDX-License-Identifier: BUSL-1.1

//! SQL ↔ WASM type mapping.

use nodedb_types::columnar::{ColumnType, FloatWidth, IntWidth};
use wasmtime::ValType;

/// Map a SQL type string to a WASM value type.
///
/// Scalar types map directly. Composite types (ROW) map to i32 pointer
/// into WASM linear memory where the struct is serialized as MessagePack.
/// An array type, `FLOAT[]` included, maps to one i32 pointer.
pub fn sql_type_to_wasm(sql_type: &str) -> Option<ValType> {
    // The declared width decides, as it does for a column.
    match sql_type.parse::<ColumnType>() {
        Ok(ColumnType::Int64) => {
            return IntWidth::from_declared_type(sql_type).map(|width| match width {
                IntWidth::I16 | IntWidth::I32 => ValType::I32,
                IntWidth::I64 => ValType::I64,
            });
        }
        Ok(ColumnType::Float64) => {
            return FloatWidth::from_declared_type(sql_type).map(|width| match width {
                FloatWidth::F32 => ValType::F32,
                FloatWidth::F64 => ValType::F64,
            });
        }
        _ => {}
    }
    let upper = sql_type.to_uppercase();
    match upper.as_str() {
        "BOOLEAN" | "BOOL" => Some(ValType::I32),
        "TEXT" | "VARCHAR" | "STRING" => Some(ValType::I32), // ptr to linear memory
        "BYTEA" | "BLOB" => Some(ValType::I32),
        _ => {
            // ROW/RECORD composites + array types → i32 pointer to linear memory.
            if upper.starts_with("ROW(") || upper.starts_with("RECORD") || upper.ends_with("[]") {
                Some(ValType::I32)
            } else {
                None
            }
        }
    }
}

/// Check if a SQL type is a composite ROW type.
pub fn is_composite_type(sql_type: &str) -> bool {
    let upper = sql_type.to_uppercase();
    upper.starts_with("ROW(") || upper.starts_with("RECORD")
}

/// Check if a SQL type is an array type.
pub fn is_array_type(sql_type: &str) -> bool {
    sql_type.to_uppercase().ends_with("[]")
}

/// Map a WASM value type back to a SQL type string.
pub fn wasm_type_to_sql(wasm_type: &ValType) -> &'static str {
    match wasm_type {
        ValType::I32 => "INT",
        ValType::I64 => "BIGINT",
        ValType::F32 => "FLOAT",
        ValType::F64 => "DOUBLE",
        _ => "TEXT",
    }
}

/// Whether two scalar value types are the same. [`sql_type_to_wasm`] yields
/// only the four numeric types.
fn valtype_eq(a: &ValType, b: &ValType) -> bool {
    matches!(
        (a, b),
        (ValType::I32, ValType::I32)
            | (ValType::I64, ValType::I64)
            | (ValType::F32, ValType::F32)
            | (ValType::F64, ValType::F64)
    )
}

/// Validate that a WASM module's exported function signature matches
/// the declared SQL parameter types and return type.
pub fn validate_signature(
    module: &wasmtime::Module,
    export_name: &str,
    param_types: &[&str],
    return_type: &str,
) -> crate::Result<()> {
    let func_type = module
        .exports()
        .find(|e| e.name() == export_name)
        .and_then(|e| e.ty().func().cloned())
        .ok_or_else(|| crate::Error::BadRequest {
            detail: format!("WASM module does not export function '{export_name}'"),
        })?;

    let wasm_params: Vec<_> = func_type.params().collect();
    if wasm_params.len() != param_types.len() {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "WASM function '{export_name}' has {} parameters, expected {}",
                wasm_params.len(),
                param_types.len()
            ),
        });
    }

    for (i, (wasm_ty, sql_ty)) in wasm_params.iter().zip(param_types.iter()).enumerate() {
        let expected = sql_type_to_wasm(sql_ty).ok_or_else(|| crate::Error::BadRequest {
            detail: format!("unsupported SQL type '{sql_ty}' for WASM parameter {i}"),
        })?;
        if !valtype_eq(wasm_ty, &expected) {
            return Err(crate::Error::BadRequest {
                detail: format!(
                    "WASM parameter {i}: expected {expected:?} for SQL type '{sql_ty}', got {wasm_ty:?}"
                ),
            });
        }
    }

    let wasm_returns: Vec<_> = func_type.results().collect();
    if wasm_returns.len() != 1 {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "WASM function '{export_name}' must return exactly 1 value, returns {}",
                wasm_returns.len()
            ),
        });
    }
    let expected_ret = sql_type_to_wasm(return_type).ok_or_else(|| crate::Error::BadRequest {
        detail: format!("unsupported SQL return type '{return_type}'"),
    })?;
    if !valtype_eq(&wasm_returns[0], &expected_ret) {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "WASM return type mismatch: expected {expected_ret:?}, got {:?}",
                wasm_returns[0]
            ),
        });
    }

    Ok(())
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
