// SPDX-License-Identifier: BUSL-1.1

//! Frame encoding and identity re-validation helpers for push change streams.

use std::sync::Arc;

use nodedb_types::protocol::{NativeResponse, ResponseStatus};

use super::codec::{self, FrameFormat};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::jwks::registry::validate::check_verified_jwt_active;
use crate::control::server::conn_stream::ConnStream;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::shared::ddl::neutral::change_read_gate::current_delivery_identity;
use crate::control::server::shared::ddl::neutral::consumer_group::commit::authorize_offset_commit;
use crate::control::server::shared::ddl::neutral::consumer_group::propose_commit_offsets;
use std::collections::BTreeMap;

use crate::control::state::SharedState;
use crate::event::cdc::CdcEvent;
use crate::event::cdc::buffer::StreamBuffer;
use crate::event::cdc::consumer_group::PartitionOffset;
use crate::event::cdc::offset::CdcOffset;
use crate::types::DatabaseId;
use nodedb_types::protocol::{RequestFields, TextFields};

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
                        .map(nodedb_types::conversion::json_to_value_ref)
                        .unwrap_or(nodedb_types::Value::Null),
                    ev.new_value
                        .as_ref()
                        .map(nodedb_types::conversion::json_to_value_ref)
                        .unwrap_or(nodedb_types::Value::Null),
                    nodedb_types::Value::Integer(ev.event_time as i64),
                ]
            })
            .collect(),
    );
    resp
}

/// Outcome of handling one `OpCode::AckChangeStream` frame.
pub(super) enum AckOutcome {
    Committed { credits: u32, resp: NativeResponse },
    Rejected(NativeResponse),
    AuthRevoked(NativeResponse),
}

/// Parameters shared across `AckChangeStream` calls on one subscription.
pub(super) struct AckCtx<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub verified_jwt: Option<&'a VerifiedJwtClaims>,
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub stream_name: &'a str,
    pub group_name: &'a str,
    pub partition_filter: Option<u32>,
}

/// Authorize, validate, and durably commit one `OpCode::AckChangeStream`.
pub(super) async fn handle_ack_change_stream(
    ctx: &AckCtx<'_>,
    ack_seq: u64,
    fields: &RequestFields,
) -> AckOutcome {
    if let Some(err) = check_auth_still_valid(ctx.state, ctx.identity, ctx.verified_jwt) {
        return AckOutcome::AuthRevoked(sqlstate_error(ack_seq, "28000", err));
    }
    let (ack_part, ack_off, add_credits) = match fields {
        RequestFields::Text(tf) => (
            tf.partition.unwrap_or(0),
            tf.cursor.as_deref(),
            tf.credits.unwrap_or(1),
        ),
        _ => (0, None, 1),
    };
    if let Some(p) = ctx.partition_filter
        && ack_part != p
    {
        return AckOutcome::Rejected(sqlstate_error(
            ack_seq,
            "22023",
            format!("ack partition {ack_part} does not match subscribed partition {p}"),
        ));
    }
    let Some(offset_str) = ack_off.and_then(|b| std::str::from_utf8(b).ok()) else {
        return AckOutcome::Rejected(sqlstate_error(
            ack_seq,
            "22023",
            "missing or invalid cursor offset",
        ));
    };
    let Ok(offset) = offset_str.parse::<CdcOffset>() else {
        return AckOutcome::Rejected(sqlstate_error(ack_seq, "22023", "invalid offset token"));
    };
    if let Err(err) =
        authorize_offset_commit(ctx.state, ctx.identity, ctx.database_id, ctx.stream_name)
    {
        return AckOutcome::Rejected(sqlstate_error(ack_seq, &err.sqlstate, err.message));
    }
    let lock = ctx.state.group_registry.lifecycle_lock(
        ctx.database_id,
        ctx.tenant_id,
        ctx.stream_name,
        ctx.group_name,
    );
    let _guard = lock.lock().await;
    let Some(def) = ctx.state.group_registry.get(
        ctx.database_id,
        ctx.tenant_id,
        ctx.stream_name,
        ctx.group_name,
    ) else {
        return AckOutcome::Rejected(sqlstate_error(ack_seq, "42704", "consumer group not found"));
    };
    let commit_res = propose_commit_offsets(
        ctx.state,
        &def,
        vec![PartitionOffset {
            partition_id: ack_part,
            committed_offset: offset,
        }],
    )
    .await;
    drop(_guard);
    match commit_res {
        Ok(()) => AckOutcome::Committed {
            credits: add_credits,
            resp: NativeResponse::ok(ack_seq),
        },
        Err(err) => AckOutcome::Rejected(sqlstate_error(ack_seq, &err.sqlstate, err.message)),
    }
}

/// Ensure the stream (or topic) and consumer group exist, returning a `42704`
/// error frame otherwise.
pub(super) fn validate_stream_and_group(
    state: &SharedState,
    sub_seq: u64,
    database_id: DatabaseId,
    tenant_id: u64,
    stream_name: &str,
    group_name: &str,
) -> Option<NativeResponse> {
    let stream_exists = if let Some(topic) = stream_name.strip_prefix("topic:") {
        state
            .ep_topic_registry
            .get(database_id, tenant_id, topic)
            .is_some()
    } else {
        state
            .stream_registry
            .get(database_id, tenant_id, stream_name)
            .is_some()
    };
    if !stream_exists {
        return Some(sqlstate_error(
            sub_seq,
            "42704",
            format!("change stream '{stream_name}' does not exist"),
        ));
    }
    if state
        .group_registry
        .get(database_id, tenant_id, stream_name, group_name)
        .is_none()
    {
        return Some(sqlstate_error(
            sub_seq,
            "42704",
            format!("consumer group '{group_name}' does not exist on stream '{stream_name}'"),
        ));
    }
    None
}

/// Initial buffer handle, cursors, and parsed start position for one subscriber.
pub(super) struct InitCursors {
    pub stream_buffer: Option<Arc<StreamBuffer>>,
    pub cursors: BTreeMap<u32, CdcOffset>,
    pub parsed_start: Option<CdcOffset>,
    pub is_committed_mode: bool,
}

/// Ensure the stream buffer exists BEFORE reading initial tails or registering
/// `notified()`, otherwise subscribing before the first write leaves
/// `notifier == None` and blocks forever on `pending()`.
pub(super) fn init_stream_cursors(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    stream_name: &str,
    group_name: &str,
    fields: &TextFields,
) -> InitCursors {
    let mut cursors: BTreeMap<u32, CdcOffset> = BTreeMap::new();
    let start_token = fields
        .cursor
        .as_deref()
        .and_then(|b| std::str::from_utf8(b).ok())
        .unwrap_or("committed");
    let parsed_start = if matches!(start_token, "committed" | "latest" | "earliest") {
        None
    } else {
        start_token.parse::<CdcOffset>().ok()
    };
    let stream_buffer = state
        .stream_registry
        .get(database_id, tenant_id, stream_name)
        .map(|def| {
            state
                .cdc_router
                .ensure_buffer(database_id, tenant_id, stream_name, &def.retention)
        })
        .or_else(|| {
            state
                .cdc_router
                .get_buffer(database_id, tenant_id, stream_name)
        });

    let is_committed_mode = parsed_start.is_none() && start_token == "committed";
    if let Some(p) = fields.partition {
        let initial_offset = match parsed_start {
            Some(off) => off,
            None if start_token == "earliest" => CdcOffset::ZERO,
            None if start_token == "latest" => stream_buffer
                .as_ref()
                .and_then(|b| b.partition_tails().get(&p).copied())
                .unwrap_or(CdcOffset::ZERO),
            None => {
                state
                    .offset_store
                    .get_offset(database_id, tenant_id, stream_name, group_name, p)
            }
        };
        cursors.insert(p, initial_offset);
    } else {
        if is_committed_mode {
            for po in
                state
                    .offset_store
                    .get_all_offsets(database_id, tenant_id, stream_name, group_name)
            {
                cursors.insert(po.partition_id, po.committed_offset);
            }
        }
        if let Some(buf) = &stream_buffer {
            for (p, tail) in buf.partition_tails() {
                cursors.entry(p).or_insert_with(|| match parsed_start {
                    Some(off) => off,
                    None if start_token == "latest" => tail,
                    None if start_token == "earliest" => CdcOffset::ZERO,
                    None => state.offset_store.get_offset(
                        database_id,
                        tenant_id,
                        stream_name,
                        group_name,
                        p,
                    ),
                });
            }
        }
    }

    InitCursors {
        stream_buffer,
        cursors,
        parsed_start,
        is_committed_mode,
    }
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
