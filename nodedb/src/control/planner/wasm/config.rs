// SPDX-License-Identifier: BUSL-1.1

//! WASM UDF runtime configuration.

/// Largest number of tables one module can define.
pub(super) const MAX_TABLES: u32 = 4;
/// Largest number of elements one table can hold.
pub(super) const MAX_TABLE_ELEMENTS: u64 = 100_000;

/// Configuration for the WASM UDF runtime.
pub struct WasmConfig {
    /// Default fuel budget per invocation (default 1_000_000).
    pub default_fuel: u64,
    /// Largest fuel budget a function can ask for (default 1_000_000_000).
    pub max_fuel: u64,
    /// Default linear memory limit in bytes applied when creating WASM
    /// functions and aggregates (default 16 MB).
    pub default_memory_bytes: usize,
    /// Smallest memory limit a function can ask for (one 64 KiB page).
    pub min_memory_bytes: usize,
    /// Largest memory limit a function can ask for (default 256 MB).
    pub max_memory_bytes: usize,
    /// Maximum `.wasm` binary size in bytes (default 10 MB).
    pub max_binary_size: usize,
}

impl Default for WasmConfig {
    fn default() -> Self {
        Self {
            default_fuel: 1_000_000,
            max_fuel: 1_000_000_000,
            default_memory_bytes: 16 * 1024 * 1024,
            min_memory_bytes: 64 * 1024,
            max_memory_bytes: 256 * 1024 * 1024,
            max_binary_size: 10 * 1024 * 1024,
        }
    }
}
