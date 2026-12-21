// SPDX-License-Identifier: BUSL-1.1

//! Boot-time surrogate registry recovery.
//!
//! Reads the persisted high-watermark from any
//! [`SurrogateHwmPersist`] and seeds a fresh
//! [`SurrogateRegistry`] whose next allocation is `hwm + 1`.
//!
//! S1 wires this into `SharedState` / `CoreLoop` startup. For S0 the
//! function is exposed standalone; the test below covers the full
//! round-trip without depending on the real boot path.

use super::persist::SurrogateHwmPersist;
use super::registry::SurrogateRegistry;

#[cfg(test)]
use super::registry::SurrogateRegistryMode;

/// Read the persisted hwm and return a registry seeded past it.
///
/// On a fresh database (no checkpoint yet) the persist layer returns `0`,
/// which seeds the registry such that the first allocation returns
/// `Surrogate(1)`.
pub fn bootstrap_registry(persist: &dyn SurrogateHwmPersist) -> crate::Result<SurrogateRegistry> {
    let hwm = persist.load()?;
    Ok(SurrogateRegistry::from_persisted_hwm(hwm))
}

#[cfg(test)]
#[path = "bootstrap_tests.rs"]
mod tests;
