// SPDX-License-Identifier: BUSL-1.1

//! The JSON rows of one WebSocket SQL statement's tasks.
//!
//! Every payload takes the materialized shaping HTTP takes, so a statement
//! answers the same rows on both routes.

use std::sync::Arc;

use crate::bridge::envelope::{PhysicalPlan, Response, Status, describe_row_context};
use crate::control::local_dispatch::reject_data_plane_error;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::redaction::{QueryRedaction, redact_decoded_value};
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::describe_plan;
use crate::control::state::SharedState;
use crate::data::executor::response_codec::decode_row_payload_to_json;
use crate::types::{DatabaseId, TenantId};

use super::super::result_shape::{HttpShaped, adds_no_row, shape_http_payload};

/// What every task of one statement is shaped with.
pub(super) struct StatementRows<'a> {
    pub(super) shared: &'a Arc<SharedState>,
    pub(super) output_schema: &'a OutputSchema,
    pub(super) database_id: DatabaseId,
    pub(super) tenant_id: TenantId,
    /// Resolved once for the statement, so every task's rows are masked by
    /// one policy snapshot.
    pub(super) redaction: &'a QueryRedaction,
    pub(super) sequences: &'a SessionSequenceAccess<'a>,
}

impl StatementRows<'_> {
    /// Append the rows of one Data-Plane response. A refusal is its typed
    /// error. A point lookup that found no row has the status `NotFound`.
    pub(super) async fn append_response(
        &self,
        rows: &mut Vec<serde_json::Value>,
        plan: &PhysicalPlan,
        response: &Response,
    ) -> crate::Result<()> {
        reject_data_plane_error(response)?;
        let found = response.status != Status::NotFound;
        self.append_payload(rows, plan, response.payload.as_ref(), found)
            .await
    }

    /// Append the rows of one payload `plan` produced.
    ///
    /// A row payload takes the SELECT list, computed columns, column
    /// redaction and typed cells. A tag or count payload answers as its
    /// decoded value, masked by the same redaction.
    pub(super) async fn append_payload(
        &self,
        rows: &mut Vec<serde_json::Value>,
        plan: &PhysicalPlan,
        payload: &[u8],
        found: bool,
    ) -> crate::Result<()> {
        let plan_kind = describe_plan(plan);
        if adds_no_row(payload, plan_kind) {
            return Ok(());
        }
        // Boxed: search naming nests the gateway future, and inlining it in
        // the statement future nests past the layout limit.
        let shaped = Box::pin(shape_http_payload(MaterializedShapeRequest {
            payload,
            found,
            plan,
            plan_kind,
            projection: Some(self.output_schema),
            state: self.shared,
            database_id: self.database_id,
            tenant_id: self.tenant_id,
            redaction: Some(self.redaction.ctx(&self.shared.redaction)),
            sequences: Some(self.sequences),
        }))
        .await?;
        match shaped {
            HttpShaped::Rows { rows: shaped, .. } => rows.extend(shaped),
            HttpShaped::Passthrough => rows.push(self.masked_value(plan, payload)?),
        }
        Ok(())
    }

    /// The decoded value of a tag or count payload, with column redaction
    /// applied. A payload that is not JSON answers as its text.
    fn masked_value(
        &self,
        plan: &PhysicalPlan,
        payload: &[u8],
    ) -> crate::Result<serde_json::Value> {
        let context = describe_row_context(plan);
        let json = decode_row_payload_to_json(payload, context)?;
        Ok(match sonic_rs::from_str::<serde_json::Value>(&json) {
            Ok(mut value) => {
                redact_decoded_value(
                    Some(self.redaction),
                    &self.shared.redaction,
                    context,
                    &mut value,
                );
                value
            }
            Err(_) => serde_json::Value::String(json),
        })
    }
}
