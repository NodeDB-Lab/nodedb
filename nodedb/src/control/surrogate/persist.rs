// SPDX-License-Identifier: BUSL-1.1

//! Surrogate hwm persistence trait + concrete `SystemCatalog`-backed impl.
//!
//! The redb storage layout (singleton `_system.surrogate_hwm` table) lives
//! in `crate::control::security::catalog::surrogate_hwm`, alongside the
//! other catalog ops. This module exposes the trait the registry
//! depends on, plus a thin handle that delegates to the catalog.
//!
//! ## Boundary
//!
//! `SurrogateRegistry::flush` calls `checkpoint(hwm)`. The boot path
//! reads `load()` and seeds a fresh registry via
//! `SurrogateRegistry::from_persisted_hwm`.
//!
//! The production checkpoint also appends a `RecordType::SurrogateAlloc`
//! WAL record, so boot replay rebuilds the hwm when the redb table has
//! fallen behind.

use std::sync::Arc;

use crate::control::security::catalog::SystemCatalog;
pub use crate::control::security::catalog::surrogate_hwm::SURROGATE_HWM;

/// Pluggable persistence boundary. Tests substitute an in-memory store;
/// production wires [`SystemCatalogHwm`].
pub trait SurrogateHwmPersist: Send + Sync {
    /// Persist the current high-watermark. Called by
    /// `SurrogateRegistry::flush` whenever the periodic-flush thresholds
    /// (1024 ops or 200 ms) are tripped.
    fn checkpoint(&self, hwm: u32) -> crate::Result<()>;

    /// Load the persisted high-watermark, or `0` if none has been
    /// recorded yet (fresh database).
    fn load(&self) -> crate::Result<u32>;
}

/// `SystemCatalog`-backed persistence — delegates to
/// `put_surrogate_hwm` / `get_surrogate_hwm`.
pub struct SystemCatalogHwm {
    catalog: Arc<SystemCatalog>,
}

impl SystemCatalogHwm {
    pub fn new(catalog: Arc<SystemCatalog>) -> Self {
        Self { catalog }
    }
}

impl SurrogateHwmPersist for SystemCatalogHwm {
    fn checkpoint(&self, hwm: u32) -> crate::Result<()> {
        self.catalog.put_surrogate_hwm(hwm)
    }

    fn load(&self) -> crate::Result<u32> {
        self.catalog.get_surrogate_hwm()
    }
}

#[cfg(test)]
#[path = "persist_tests.rs"]
mod tests;
