// SPDX-License-Identifier: BUSL-1.1

//! [`OriginApplyEngine`] — Control-Plane side of array op application on Origin.
//!
//! On Origin, array engine state (`ArrayEngine`) lives in the Data Plane
//! (`!Send`, TPC thread). The Control Plane cannot own or mutate it directly.
//!
//! This struct provides the **Control-Plane-facing checks** that mirror the
//! [`nodedb_array::sync::ApplyEngine`] contract:
//!
//! - Schema HLC gating (`schema_hlc`)
//! - Idempotency (`already_seen`)
//!
//! The actual cell-level writes (`apply_put`, `apply_delete`, `apply_erase`)
//! are dispatched to the Data Plane via `PhysicalPlan::Array` in
//! [`super::inbound`] — the same pattern used by the Timeseries ingest path.
//! `OriginApplyEngine` does **not** implement `ApplyEngine` directly because
//! the trait's `&mut self` dispatch methods would require Data Plane access
//! that is unavailable on the Control Plane.

use std::sync::Arc;

use super::op_log::OriginOpLog;
use super::schema_registry::OriginSchemaRegistry;
use nodedb_array::sync::hlc::Hlc;

/// Control-Plane facing checks for Origin array op application.
///
/// Wraps the per-node schema registry and op-log. Used by `OriginArrayInbound`
/// to gate ops before dispatching them to the Data Plane.
pub struct OriginApplyEngine {
    pub(super) schemas: Arc<OriginSchemaRegistry>,
    pub(super) op_log: Arc<OriginOpLog>,
}

impl OriginApplyEngine {
    /// Construct from component parts.
    pub fn new(schemas: Arc<OriginSchemaRegistry>, op_log: Arc<OriginOpLog>) -> Self {
        Self { schemas, op_log }
    }

    /// Return the current schema HLC for `array`, or `None` if the array is
    /// not known to this replica.
    pub fn schema_hlc(&self, array: &str) -> Option<Hlc> {
        self.schemas.schema_hlc(array)
    }

    /// Return the schema HLC in an explicit database scope.
    pub fn schema_hlc_in_database(
        &self,
        database_id: crate::types::DatabaseId,
        tenant_id: u64,
        array: &str,
    ) -> Option<Hlc> {
        self.schemas
            .schema_hlc_in_database(database_id, tenant_id, array)
    }

    /// Return `true` if an op with `hlc` has already been applied to `array`.
    ///
    /// Performs a point scan on the op-log: if the key `(array, hlc)` exists,
    /// the op was previously applied.
    pub fn already_seen(&self, array: &str, hlc: Hlc) -> crate::Result<bool> {
        self.already_seen_in_database(crate::types::DatabaseId::DEFAULT, 0, array, hlc)
    }

    /// Check idempotency in an explicit database scope. An unreadable op log
    /// is an error, so the caller decides what an unknown answer means.
    pub fn already_seen_in_database(
        &self,
        database_id: crate::types::DatabaseId,
        tenant_id: u64,
        array: &str,
        hlc: Hlc,
    ) -> crate::Result<bool> {
        let mut iter = self
            .op_log
            .scan_range_in_database(database_id, tenant_id, array, hlc, hlc)
            .map_err(|e| crate::Error::Storage {
                engine: "array_sync".into(),
                detail: format!("op log read for '{array}': {e}"),
            })?;
        Ok(iter.next().is_some())
    }

    /// Record that an op has been applied by appending it to the durable op-log.
    ///
    /// Called by `OriginArrayInbound` after a successful Data Plane dispatch so
    /// future `already_seen` calls return `true` for the same `(array, hlc)`.
    pub fn record_applied(
        &self,
        op: &nodedb_array::sync::op::ArrayOp,
    ) -> nodedb_array::error::ArrayResult<()> {
        self.op_log
            .append_in_database(crate::types::DatabaseId::DEFAULT, 0, op)
    }

    /// Record an op under an explicit database scope while preserving the
    /// wire-visible array name in the caller's original operation.
    pub fn record_applied_in_database(
        &self,
        database_id: crate::types::DatabaseId,
        tenant_id: u64,
        op: &nodedb_array::sync::op::ArrayOp,
    ) -> nodedb_array::error::ArrayResult<()> {
        self.op_log.append_in_database(database_id, tenant_id, op)
    }
}
