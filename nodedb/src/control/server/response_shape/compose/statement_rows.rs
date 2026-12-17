// SPDX-License-Identifier: BUSL-1.1

//! One statement's per-task shaping: every reader of a SELECT's rows calls it.
//!
//! A plain SELECT, a cursor's `DECLARE` and a `COPY ... TO` export all shape
//! their task payloads here. Each one then reads the same columns, the same
//! column order, the same masked cells and the same Control-Plane values.

use nodedb_types::NodeDbError;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::auth_context::AuthContext;
use crate::control::sequence::SequenceAccess;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::redaction::QueryRedaction;
use super::super::request::MaterializedShapeRequest;
use super::super::schema::OutputSchema;
use super::super::types::PlanKind;
use super::materialized::{ShapeOutcome, shape_response_materialized};

/// What one statement's task payloads shape against.
pub struct StatementShaper<'a> {
    pub state: &'a SharedState,
    /// The requester's auth context. The column redaction resolves from it.
    pub auth: &'a AuthContext,
    pub tenant_id: TenantId,
    /// The statement's announced output columns, when it announced any.
    pub projection: Option<&'a OutputSchema>,
    /// The sequence access the projection's Control-Plane columns read.
    pub sequences: &'a (dyn SequenceAccess + Sync),
}

impl StatementShaper<'_> {
    /// Shape `payload`, the answer `plan` gave as `plan_kind` in
    /// `database_id`. The plan's column redaction applies to every row.
    pub async fn shape(
        &self,
        plan: &PhysicalPlan,
        plan_kind: PlanKind,
        database_id: DatabaseId,
        payload: &[u8],
        found: bool,
    ) -> Result<ShapeOutcome, NodeDbError> {
        let redaction = QueryRedaction::for_plan(self.tenant_id, database_id, self.auth, plan);
        shape_response_materialized(MaterializedShapeRequest {
            payload,
            found,
            plan,
            plan_kind,
            projection: self.projection,
            state: self.state,
            database_id,
            tenant_id: self.tenant_id,
            redaction: Some(redaction.ctx(&self.state.redaction)),
            sequences: Some(self.sequences),
        })
        .await
    }
}
