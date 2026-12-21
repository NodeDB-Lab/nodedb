// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use tracing::info;

use nodedb_mem::EngineId;
use nodedb_mem::governor::{GovernorConfig, MemoryGovernor};

use crate::config::engine::EngineByteBudgets;

/// Initialize the memory governor from engine byte budgets.
///
/// Called once at startup. The returned governor is shared (via `Arc`)
/// across the Control Plane and all Data Plane cores.
///
/// `budgets` carries a byte limit for every [`EngineId`] —
/// [`nodedb_mem::EngineLimits`] is total by construction, so a partial
/// registration cannot compile.
/// [`EngineByteBudgets`] is built by
/// [`crate::config::EngineConfig::to_byte_budgets`], which derives one
/// entry per `EngineId::ALL` member with a strictly-positive fraction.
pub fn init_governor(
    global_ceiling: usize,
    budgets: &EngineByteBudgets,
) -> crate::Result<Arc<MemoryGovernor>> {
    let engine_limits = budgets.as_engine_limits().clone();

    let config = GovernorConfig {
        global_ceiling,
        engine_limits,
    };

    let governor = MemoryGovernor::new(config).map_err(|e| crate::Error::Config {
        detail: format!("failed to initialize memory governor: {e}"),
    })?;

    info!(
        global_ceiling,
        engines = EngineId::ALL.len(),
        total_engine_budget = budgets.total(),
        "memory governor initialized"
    );

    Ok(Arc::new(governor))
}

#[cfg(test)]
#[path = "startup_tests.rs"]
mod tests;
