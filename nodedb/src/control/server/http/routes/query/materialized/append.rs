// SPDX-License-Identifier: BUSL-1.1

//! Per-task helpers the dispatch loop and the orchestrated plans share:
//! metering, and shaping one task's answer into the statement's JSON rows.

use crate::bridge::envelope::Status;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::types::PlanKind;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::types::{DatabaseId, TenantId};

use super::super::super::super::auth::{ApiError, AppState};
use super::super::super::result_shape::{
    HttpShaped, passthrough_json_row, shape_error_to_api, shape_http_payload,
};
use super::encode::response_error;

/// Meter one task's dispatch after its rows are appended to `result_rows` —
/// the row count is the delta since `rows_before`.
pub(super) fn meter_task_dispatch(
    state: &crate::control::state::SharedState,
    scope: &RequestAuthScope<'_>,
    info: &Option<PlanMeteringInfo>,
    rows_before: usize,
    result_rows: &[serde_json::Value],
) {
    if let Some(info) = info {
        let task_rows = (result_rows.len() - rows_before) as u64;
        meter_dispatch(state, scope, info, Some(task_rows));
    }
}

/// Everything one task's answer needs to be shaped and appended. Resolved
/// once per task and reused for every payload the task produced.
pub(super) struct ShapedAppend<'a> {
    pub(super) plan: &'a crate::bridge::envelope::PhysicalPlan,
    pub(super) plan_kind: PlanKind,
    pub(super) output_schema: &'a OutputSchema,
    pub(super) state: &'a AppState,
    pub(super) database_id: DatabaseId,
    pub(super) tenant_id: TenantId,
    pub(super) redaction: &'a QueryRedaction,
}

/// Shaped JSON rows and optional announced column headers accumulated across a
/// statement's tasks.
#[derive(Default)]
pub(super) struct ShapedJsonResult {
    pub(super) columns: Option<Vec<String>>,
    pub(super) rows: Vec<serde_json::Value>,
}

/// Shape a response. A refusal becomes the HTTP error its code maps to.
pub(super) async fn append_response(
    result: &mut ShapedJsonResult,
    response: crate::bridge::envelope::Response,
    append: &ShapedAppend<'_>,
) -> Result<(), ApiError> {
    if response.status != Status::Ok && response.status != Status::NotFound {
        return Err(response_error(&response));
    }
    let found = response.status != Status::NotFound;
    append_payload_with_found(result, &response.payload.to_vec(), append, found).await
}

/// Shape one payload into rows (preserving column headers even on an empty
/// query result), or pass a write's or tag's payload through as one JSON row.
/// An empty non-row payload adds nothing.
pub(super) async fn append_payload(
    result: &mut ShapedJsonResult,
    payload: &[u8],
    append: &ShapedAppend<'_>,
) -> Result<(), ApiError> {
    append_payload_with_found(result, payload, append, !payload.is_empty()).await
}

pub(super) async fn append_payload_with_found(
    result: &mut ShapedJsonResult,
    payload: &[u8],
    append: &ShapedAppend<'_>,
    found: bool,
) -> Result<(), ApiError> {
    let is_kv_get = matches!(
        append.plan,
        crate::bridge::envelope::PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Get { .. })
    );
    if payload.is_empty()
        && matches!(
            append.plan_kind,
            PlanKind::Execution | PlanKind::DmlResult(_) | PlanKind::DmlResultByOp
        )
        && !(is_kv_get && found)
    {
        return Ok(());
    }
    // HTTP carries no session: `nextval` advances the registry, `currval`
    // reports "not yet called in this session".
    let sequences = crate::control::sequence::SessionSequenceAccess::for_session(
        &append.state.shared,
        None,
        append.database_id,
        append.tenant_id,
    );
    match shape_http_payload(MaterializedShapeRequest {
        payload,
        found,
        plan: append.plan,
        plan_kind: append.plan_kind,
        projection: Some(append.output_schema),
        state: &append.state.shared,
        database_id: append.database_id,
        tenant_id: append.tenant_id,
        redaction: Some(append.redaction.ctx(&append.state.shared.redaction)),
        sequences: Some(&sequences),
    })
    .await
    {
        Ok(HttpShaped::Rows { columns, rows }) => {
            if result.columns.is_none() && !columns.is_empty() {
                result.columns = Some(columns);
            }
            result.rows.extend(rows);
        }
        Ok(HttpShaped::Passthrough) => result.rows.push(passthrough_json_row(payload)),
        Err(e) => return Err(shape_error_to_api(e)),
    }
    Ok(())
}
