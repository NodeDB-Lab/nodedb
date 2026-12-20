// SPDX-License-Identifier: BUSL-1.1

//! Frame encoding and identity re-validation helpers for push change streams.

use std::sync::Arc;

use nodedb_types::protocol::{NativeResponse, ResponseStatus};

use super::codec::{self, FrameFormat};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::jwks::registry::validate::check_verified_jwt_active;
use crate::control::server::conn_stream::ConnStream;
use crate::control::server::shared::ddl::neutral::change_read_gate::current_delivery_identity;
use crate::control::state::SharedState;
use crate::event::cdc::CdcEvent;

/// Verify that the subscription's optional actor JWT and base delivery
/// identity remain active before emitting a batch or heartbeat.
pub(super) fn check_auth_still_valid(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    verified_jwt: Option<&VerifiedJwtClaims>,
) -> Option<&'static str> {
    if let Some(jwt) = verified_jwt
        && let Err(_e) = check_verified_jwt_active(state.jwks_registry.as_deref(), jwt)
    {
        return Some("request_auth JWT expired or revoked");
    }
    if current_delivery_identity(state, identity).is_none() {
        return Some("session identity revoked or expired");
    }
    None
}

/// Encode a `CHANGE_BATCH` partial response frame from deliverable events.
pub(super) fn build_change_batch_response(seq: u64, events: &[Arc<CdcEvent>]) -> NativeResponse {
    let mut resp = NativeResponse::ok(seq);
    resp.status = ResponseStatus::Partial;
    resp.command = Some("CHANGE_BATCH".into());
    resp.columns = Some(vec![
        "offset".into(),
        "partition".into(),
        "op".into(),
        "collection".into(),
        "key".into(),
        "old_value".into(),
        "new_value".into(),
        "timestamp_ms".into(),
    ]);
    resp.rows = Some(
        events
            .iter()
            .map(|ev| {
                vec![
                    nodedb_types::Value::String(ev.offset_token()),
                    nodedb_types::Value::Integer(ev.partition as i64),
                    nodedb_types::Value::String(ev.op.clone()),
                    nodedb_types::Value::String(ev.collection.clone()),
                    nodedb_types::Value::String(ev.row_id.clone()),
                    ev.old_value
                        .as_ref()
                        .map(|v| nodedb_types::Value::String(v.to_string()))
                        .unwrap_or(nodedb_types::Value::Null),
                    ev.new_value
                        .as_ref()
                        .map(|v| nodedb_types::Value::String(v.to_string()))
                        .unwrap_or(nodedb_types::Value::Null),
                    nodedb_types::Value::Integer(ev.event_time as i64),
                ]
            })
            .collect(),
    );
    resp
}

/// Encode and write a single pre-split response frame.
pub(super) async fn write_single_response(
    stream: &mut ConnStream,
    resp: &NativeResponse,
    format: FrameFormat,
) {
    if let Ok(bytes) = codec::encode_response(resp, format) {
        let _ = codec::write_frame(stream, &bytes).await;
    }
}
