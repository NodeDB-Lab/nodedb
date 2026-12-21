// SPDX-License-Identifier: BUSL-1.1

//! Per-handler memory-pressure gate for writes.

use nodedb_mem::{EngineId, PressureLevel};
use tracing::warn;

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// Check engine-level memory pressure at the start of a write handler.
    ///
    /// - `Normal` / `Warning`: returns `None` — proceed normally.
    /// - `Critical`: increments the critical metric counter, returns `None`
    ///   (handler proceeds; engine-specific flush is the handler's own
    ///   responsibility — see timeseries ingest for the pattern).
    /// - `Emergency`: increments the emergency metric counter, returns
    ///   `Some(Response)` with `ErrorCode::Backpressure`. The caller must
    ///   return this response immediately without executing the write.
    pub fn check_engine_pressure(
        &self,
        task: &ExecutionTask,
        engine: EngineId,
    ) -> Option<Response> {
        if self
            .governor
            .is_tenant_over_budget(task.request.database_id, task.request.tenant_id, 0)
        {
            if let Some(m) = &self.metrics {
                m.record_backpressure_emergency(&engine.to_string());
            }
            warn!(
                core = self.core_id,
                engine = %engine,
                database = ?task.request.database_id,
                tenant = ?task.request.tenant_id,
                "Tenant memory quota exceeded — rejecting write with backpressure"
            );
            return Some(self.response_error(
                task,
                ErrorCode::Backpressure {
                    engine: engine.to_string(),
                },
            ));
        }
        match self.governor.engine_pressure(engine) {
            PressureLevel::Normal | PressureLevel::Warning => None,
            PressureLevel::Critical => {
                if let Some(ref m) = self.metrics {
                    m.record_backpressure_critical(&engine.to_string());
                }
                warn!(
                    core = self.core_id,
                    engine = %engine,
                    "Critical memory pressure — proceeding with engine-specific flush"
                );
                None
            }
            PressureLevel::Emergency => {
                if let Some(ref m) = self.metrics {
                    m.record_backpressure_emergency(&engine.to_string());
                }
                warn!(
                    core = self.core_id,
                    engine = %engine,
                    "Emergency memory pressure — rejecting write with backpressure"
                );
                Some(self.response_error(
                    task,
                    ErrorCode::Backpressure {
                        engine: engine.to_string(),
                    },
                ))
            }
        }
    }
}

#[cfg(test)]
#[path = "engine_check_tests.rs"]
mod tests;
