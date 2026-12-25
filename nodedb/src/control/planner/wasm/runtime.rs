// SPDX-License-Identifier: BUSL-1.1

//! WASM runtime: wasmtime Engine with compilation caching.
//!
//! The Engine is shared across all WASM UDF invocations. Module compilation
//! is expensive — pre-compiled native code is cached in-memory by module hash.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};

use sha2::{Digest, Sha256};
use wasmtime::{Config, Engine, Module};

/// Compiled modules the runtime keeps. The oldest leaves first.
const MAX_CACHED_MODULES: usize = 64;

#[derive(Default)]
struct ModuleCache {
    modules: HashMap<[u8; 32], Arc<Module>>,
    order: VecDeque<[u8; 32]>,
}

impl ModuleCache {
    fn insert(&mut self, hash: [u8; 32], module: Arc<Module>) {
        if self.modules.insert(hash, module).is_some() {
            return;
        }
        self.order.push_back(hash);
        if self.order.len() > MAX_CACHED_MODULES
            && let Some(oldest) = self.order.pop_front()
        {
            self.modules.remove(&oldest);
        }
    }
}

/// Shared WASM runtime engine with module compilation cache.
pub struct WasmRuntime {
    engine: Engine,
    /// Pre-compiled modules keyed by SHA-256 of the `.wasm` binary.
    module_cache: Mutex<ModuleCache>,
}

impl std::fmt::Debug for WasmRuntime {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WasmRuntime")
            .field("cached_modules", &self.cached_module_count())
            .finish()
    }
}

impl WasmRuntime {
    /// Create a new WASM runtime with fuel metering and memory limits enabled.
    pub fn new() -> crate::Result<Self> {
        let mut config = Config::new();
        config.consume_fuel(true);
        // One input gives the same result bits on every node.
        config.cranelift_nan_canonicalization(true);
        config.relaxed_simd_deterministic(true);
        // The memory limit covers one memory.
        config.wasm_multi_memory(false);
        config.cranelift_opt_level(wasmtime::OptLevel::Speed);

        let engine = Engine::new(&config).map_err(|e| crate::Error::Internal {
            detail: format!("wasmtime engine creation failed: {e}"),
        })?;

        Ok(Self {
            engine,
            module_cache: Mutex::new(ModuleCache::default()),
        })
    }

    /// Return the process-wide shared WASM runtime so compiled modules are
    /// cached across DDL validations and UDF invocations.
    ///
    /// Only a runtime that started is kept, so a call after an error tries
    /// again. Two first calls can each build one, and both return the kept one.
    pub fn shared() -> crate::Result<Arc<Self>> {
        static SHARED: OnceLock<Arc<WasmRuntime>> = OnceLock::new();
        if let Some(runtime) = SHARED.get() {
            return Ok(Arc::clone(runtime));
        }
        let built = Arc::new(Self::new()?);
        Ok(Arc::clone(SHARED.get_or_init(|| built)))
    }

    /// Get or compile a WASM module from raw bytes.
    ///
    /// Modules are cached by SHA-256 hash of the binary. First compilation
    /// is slow (Cranelift JIT); subsequent calls return the cached module.
    pub fn get_or_compile(&self, wasm_bytes: &[u8]) -> crate::Result<Arc<Module>> {
        let hash = sha256(wasm_bytes);

        // Fast path: check cache.
        {
            let cache = self.module_cache.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(module) = cache.modules.get(&hash) {
                return Ok(Arc::clone(module));
            }
        }

        // Slow path: compile and cache.
        let arc = Arc::new(self.compile(wasm_bytes)?);

        let mut cache = self.module_cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.insert(hash, Arc::clone(&arc));

        Ok(arc)
    }

    /// Compile a module without caching it. DDL validation uses this, so a
    /// refused statement keeps no compiled code in memory.
    pub fn compile(&self, wasm_bytes: &[u8]) -> crate::Result<Module> {
        Module::new(&self.engine, wasm_bytes).map_err(|e| crate::Error::BadRequest {
            detail: format!("WASM module compilation failed: {e}"),
        })
    }

    /// Get a reference to the underlying wasmtime Engine.
    pub fn engine(&self) -> &Engine {
        &self.engine
    }

    /// Number of cached compiled modules.
    pub fn cached_module_count(&self) -> usize {
        self.module_cache
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .modules
            .len()
    }

    /// Clear the compilation cache.
    pub fn clear_cache(&self) {
        *self.module_cache.lock().unwrap_or_else(|p| p.into_inner()) = ModuleCache::default();
    }
}

/// Compute SHA-256 hash of a byte slice.
pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hasher.finalize().into()
}

/// Format a SHA-256 hash as a hex string.
pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(sha256(data))
}

#[cfg(test)]
#[path = "runtime_tests.rs"]
mod tests;
