// SPDX-License-Identifier: BUSL-1.1

//! Native response conversion for direct physical operations.

use std::collections::BTreeMap;

use nodedb_physical::physical_plan::KvOp;
use nodedb_types::Value;
use nodedb_types::protocol::{NativeResponse, ResponseStatus};

use crate::bridge::envelope::{PhysicalPlan, Response, Status};
use crate::control::server::response_shape::compose::{ShapeOutcome, shape_response_materialized};
use crate::control::server::response_shape::kv::kv_schema_for_collection;
use crate::control::server::response_shape::redaction::QueryRedaction;
use crate::control::server::response_shape::request::MaterializedShapeRequest;
use crate::control::server::response_shape::types::{
    PlanKind, ShapedRows, describe_plan, payload_to_dml_outcome,
};

use super::{
    DispatchCtx, apply_dml_outcome, error_response_to_native, error_to_native,
    shape_error_to_native, to_native_columns_rows,
};

pub(crate) async fn data_plane_response_to_native(
    ctx: &DispatchCtx<'_>,
    seq: u64,
    plan: &PhysicalPlan,
    response: &Response,
) -> NativeResponse {
    if response.status == Status::Error {
        return error_response_to_native(seq, response);
    }
    let plan_kind = describe_plan(plan);
    if response.payload.is_empty() {
        let mut native = NativeResponse::ok(seq);
        native.watermark_lsn = response.watermark_lsn.as_u64();
        // A count-bearing write with no payload is a handler bug: the count
        // reader refuses it rather than answering without a count.
        if let PlanKind::DmlResult(_) | PlanKind::DmlResultByOp = plan_kind {
            return match payload_to_dml_outcome(&[], plan_kind) {
                Ok(Some(outcome)) => {
                    apply_dml_outcome(&mut native, outcome);
                    native
                }
                Ok(None) => native,
                Err(e) => error_to_native(seq, &e),
            };
        }
        return native;
    }
    let (version, decoded_payload): (Option<u64>, std::borrow::Cow<'_, [u8]>) = if !response
        .payload
        .is_empty()
        && matches!(
            plan,
            PhysicalPlan::Document(nodedb_physical::physical_plan::DocumentOp::PointGet {
                include_version: true,
                ..
            })
        ) {
        match crate::data::executor::response_codec::decode_versioned_point_get(&response.payload) {
            Ok((ver, body)) => (Some(ver), std::borrow::Cow::Owned(body)),
            Err(e) => return error_to_native(seq, &e),
        }
    } else {
        (None, std::borrow::Cow::Borrowed(response.payload.as_ref()))
    };
    let redaction =
        QueryRedaction::for_plan(ctx.tenant_id(), ctx.database_id(), ctx.auth_context(), plan);
    match shape_response_materialized(MaterializedShapeRequest {
        payload: decoded_payload.as_ref(),
        found: response.status != crate::bridge::envelope::Status::NotFound,
        plan,
        plan_kind,
        projection: None,
        state: ctx.state,
        database_id: ctx.database_id(),
        tenant_id: ctx.tenant_id(),
        redaction: Some(redaction.ctx(&ctx.state.redaction)),
        // No projection, so no Control-Plane computed column to resolve.
        sequences: None,
    })
    .await
    {
        Ok(ShapeOutcome::Rows(mut shaped)) => {
            sync_kv_scan_key_aliases(ctx, plan, &redaction, &mut shaped);
            let (columns, rows) = to_native_columns_rows(&shaped);
            NativeResponse {
                seq,
                status: ResponseStatus::Ok,
                columns: Some(columns),
                rows: Some(rows),
                rows_affected: None,
                command: None,
                watermark_lsn: response.watermark_lsn.as_u64(),
                error: None,
                auth: None,
                warnings: shaped.notice.into_iter().collect(),
                version,
            }
        }

        // A count-bearing write reports the count and verb the payload
        // carries; an opaque execution reports neither.
        Ok(ShapeOutcome::Passthrough) => {
            let mut native = NativeResponse::ok(seq);
            native.watermark_lsn = response.watermark_lsn.as_u64();
            match payload_to_dml_outcome(&response.payload, plan_kind) {
                Ok(Some(outcome)) => apply_dml_outcome(&mut native, outcome),
                Ok(None) => {}
                Err(e) => return error_to_native(seq, &e),
            }
            native
        }
        Err(error) => shape_error_to_native(seq, &error),
    }
}

/// Keep `"key"` and the collection's declared primary-key column aligned after
/// redaction on native `KvScan` rows so neither alias exposes a redacted key.
fn sync_kv_scan_key_aliases(
    ctx: &DispatchCtx<'_>,
    plan: &PhysicalPlan,
    redaction: &QueryRedaction,
    shaped: &mut ShapedRows,
) {
    let PhysicalPlan::Kv(KvOp::Scan { collection, .. }) = plan else {
        return;
    };
    if redaction.is_inert() {
        return;
    }
    let Some(schema) = kv_schema_for_collection(ctx.state, ctx.tenant_id(), collection) else {
        return;
    };
    let Some(pk) = schema
        .columns
        .iter()
        .find(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .filter(|pk| *pk != "key")
    else {
        return;
    };
    let pk_redacted = redaction.field_has_rule(&ctx.state.redaction, pk);
    let key_redacted = redaction.field_has_rule(&ctx.state.redaction, "key");
    if !pk_redacted && !key_redacted {
        return;
    }

    let rctx = redaction.ctx(&ctx.state.redaction);
    for row in &mut shaped.rows {
        if pk_redacted && !key_redacted {
            if let Some(masked) = row.get(pk).cloned() {
                if row.contains_key("key") {
                    row.insert("key".to_string(), masked);
                }
            } else if let Some(raw_key) = row.get("key").cloned() {
                let mut scratch: BTreeMap<String, Value> =
                    BTreeMap::from([(pk.to_string(), raw_key)]);
                rctx.store.apply_flat_row_typed(
                    rctx.tenant_id,
                    rctx.roles,
                    rctx.collections,
                    &mut scratch,
                );
                if let Some(masked) = scratch.remove(pk) {
                    row.insert("key".to_string(), masked);
                }
            }
        } else if key_redacted
            && !pk_redacted
            && let Some(masked) = row.get("key").cloned()
            && row.contains_key(pk)
        {
            row.insert(pk.to_string(), masked);
        }
    }
}
