// SPDX-License-Identifier: BUSL-1.1

//! Cancel-safe, deadlock-free server push loop for `OpCode::SubscribeChangeStream`.
//!
//! Splits the connection stream via `tokio::io::split` into dedicated reader
//! and writer tasks so `codec::read_frame` is never cancelled mid-frame and
//! outbound push batches cannot head-of-line block inbound `AckChangeStream`
//! or `UnsubscribeChangeStream` frames.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use nodedb_types::protocol::{
    NativeRequest, NativeResponse, OpCode, RequestFields, ResponseStatus,
};

use super::NativeSession;
use super::change_stream_encode::{
    AckCtx, AckOutcome, InitCursors, build_change_batch_response, check_auth_still_valid,
    handle_ack_change_stream, init_stream_cursors, validate_stream_and_group,
    write_single_response,
};
use super::codec::{self, FrameFormat};
use crate::control::security::sessions::session_ended;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::shared::ddl::neutral::change_read_gate::gate_change_stream_target_allowing_rls;
use crate::control::server::shared::ddl::neutral::consumer_group::identity::canonical_stream_name;
use crate::control::state::SharedState;
use crate::event::cdc::CdcSubscriberScope;
use crate::event::cdc::consume::{
    ConsumeError, ConsumeParams, consume_local_with_offsets, consume_remote,
};
use crate::event::cdc::offset::CdcOffset;
use crate::event::cdc::rls::filter_cdc_event_rls;
use crate::types::{DatabaseId, TenantId};

const DEFAULT_CREDITS: u32 = 16;
const MAX_PUSH_CREDITS: u32 = 16;
const OUT_CHANNEL_CAP: usize = 64;
const DEFAULT_BATCH_LIMIT: usize = 128;
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);
const REMOTE_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// RAII guard that removes this subscriber from `consumer_assignments` on
/// normal exit, early error return, or panic unwind.
struct AssignmentGuard {
    state: Arc<SharedState>,
    database_id: DatabaseId,
    tenant_id: u64,
    stream_name: String,
    group_name: String,
    consumer_id: String,
}

impl Drop for AssignmentGuard {
    fn drop(&mut self) {
        self.state.consumer_assignments.leave(
            self.database_id,
            self.tenant_id,
            &self.stream_name,
            &self.group_name,
            &self.consumer_id,
        );
    }
}

/// Non-blocking send for control/error/heartbeat replies so a stalled client
/// cannot block the subscription loop; returns `false` on `Full` or `Closed`.
fn try_send_or_break(out_tx: &mpsc::Sender<NativeResponse>, resp: NativeResponse) -> bool {
    out_tx.try_send(resp).is_ok()
}

impl NativeSession {
    /// Take ownership of the connection and run a full-duplex push change
    /// stream subscription until unsubscribe, auth revocation, or disconnect.
    pub(super) async fn run_change_stream(mut self, req: NativeRequest) -> crate::Result<()> {
        let format = self.format.unwrap_or(FrameFormat::MessagePack);
        let sub_seq = req.seq;

        let Some(base_identity) = self.identity.clone() else {
            let err = sqlstate_error(sub_seq, "28000", "authentication required");
            write_single_response(&mut self.stream, &err, format).await;
            return Ok(());
        };

        if self.sessions.is_in_transaction_block(self.peer_addr) {
            let err = sqlstate_error(
                sub_seq,
                "25001",
                "SubscribeChangeStream cannot run inside a transaction block",
            );
            write_single_response(&mut self.stream, &err, format).await;
            return Ok(());
        }

        let fields = match req.fields {
            RequestFields::Text(tf) => tf,
            _ => {
                let err = sqlstate_error(
                    sub_seq,
                    "22023",
                    "SubscribeChangeStream requires text fields",
                );
                write_single_response(&mut self.stream, &err, format).await;
                return Ok(());
            }
        };

        let Some(raw_stream_name) = fields.stream_name.as_deref().filter(|s| !s.is_empty()) else {
            let err = sqlstate_error(sub_seq, "22023", "missing stream_name");
            write_single_response(&mut self.stream, &err, format).await;
            return Ok(());
        };
        let Some(group_name) = fields.consumer_group.as_deref().filter(|s| !s.is_empty()) else {
            let err = sqlstate_error(sub_seq, "22023", "missing consumer_group");
            write_single_response(&mut self.stream, &err, format).await;
            return Ok(());
        };

        let database_id = self
            .sessions
            .get_current_database(self.peer_addr)
            .unwrap_or(DatabaseId::DEFAULT);

        let base_session_id = match &self.auth_context {
            Some(ctx) => ctx.session_id.clone(),
            None => match crate::control::security::auth_context::generate_session_id() {
                Ok(sid) => sid,
                Err(e) => {
                    let err = super::dispatch::error_to_native(sub_seq, &e);
                    write_single_response(&mut self.stream, &err, format).await;
                    return Ok(());
                }
            },
        };
        let (effective_identity, effective_verified_jwt, effective_sid) =
            match fields.request_auth.as_deref() {
                Some(token) => match super::request_auth::resolve_frame_request_auth(
                    &self.state,
                    &base_identity,
                    database_id,
                    sub_seq,
                    token,
                )
                .await
                {
                    Ok((id, jwt, sid)) => (id, Some(jwt), sid),
                    Err(err_resp) => {
                        write_single_response(&mut self.stream, &err_resp, format).await;
                        return Ok(());
                    }
                },
                None => (base_identity, self.verified_jwt.clone(), base_session_id),
            };

        let tenant_id = effective_identity.tenant_id.as_u64();
        let peer_addr_str = self.peer_addr.to_string();
        let request_scope =
            match crate::control::security::request_scope::RequestAuthScope::builder(
                &effective_identity,
                self.state.auth_stores(),
            )
            .with_session_database(Some(database_id))
            .with_session_id(effective_sid)
            .with_optional_verified_jwt(effective_verified_jwt.as_ref())
            .build_for_client(&peer_addr_str)
            {
                Ok(scope) => scope,
                Err(e) => {
                    let err = super::dispatch::error_to_native(sub_seq, &e);
                    write_single_response(&mut self.stream, &err, format).await;
                    return Ok(());
                }
            };
        let auth_context = request_scope.into_resolved_scope().auth().clone();
        let stream_name =
            canonical_stream_name(&self.state, database_id, tenant_id, raw_stream_name);
        let stream_name = stream_name.as_str();

        let roles = match gate_change_stream_target_allowing_rls(
            &self.state,
            &effective_identity,
            database_id,
            stream_name,
            "SubscribeChangeStream",
        )
        .await
        {
            Ok(roles) => roles,
            Err(err) => {
                let resp = sqlstate_error(sub_seq, &err.sqlstate, err.message);
                write_single_response(&mut self.stream, &resp, format).await;
                return Ok(());
            }
        };

        if let Some(err) = validate_stream_and_group(
            &self.state,
            sub_seq,
            database_id,
            tenant_id,
            stream_name,
            group_name,
        ) {
            write_single_response(&mut self.stream, &err, format).await;
            return Ok(());
        }

        let mut scope = CdcSubscriberScope::new(TenantId::new(tenant_id), roles);
        let batch_limit = fields
            .limit
            .map(|n| (n as usize).clamp(1, 1024))
            .unwrap_or(DEFAULT_BATCH_LIMIT);
        let mut credits: u32 = fields
            .credits
            .unwrap_or(DEFAULT_CREDITS)
            .min(MAX_PUSH_CREDITS);
        let partition_filter = fields.partition;

        let consumer_id = format!("native-{}", self.peer_addr);
        self.state.consumer_assignments.join(
            database_id,
            tenant_id,
            stream_name,
            group_name,
            &consumer_id,
        );
        let _assignment_guard = AssignmentGuard {
            state: Arc::clone(&self.state),
            database_id,
            tenant_id,
            stream_name: stream_name.to_string(),
            group_name: group_name.to_string(),
            consumer_id,
        };

        let InitCursors {
            stream_buffer,
            mut cursors,
            parsed_start,
            is_committed_mode,
        } = init_stream_cursors(
            &self.state,
            database_id,
            tenant_id,
            stream_name,
            group_name,
            &fields,
        );

        let notifier = stream_buffer.as_ref().map(|b| b.notifier());

        let mut subscribed = NativeResponse::ok(sub_seq);
        subscribed.status = ResponseStatus::Partial;
        subscribed.command = Some("SUBSCRIBED".into());
        write_single_response(&mut self.stream, &subscribed, format).await;

        let (mut read_half, mut write_half) = tokio::io::split(self.stream);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<NativeRequest>(16);
        let (out_tx, mut out_rx) = mpsc::channel::<NativeResponse>(OUT_CHANNEL_CAP);
        let mut pending_batch: Option<NativeResponse> = None;
        let mut tails_version: u64 = 0;
        let crs = crate::control::crs_context::crs_context_for(&self.state);

        let reader_handle = tokio::spawn(async move {
            loop {
                match codec::read_frame(&mut read_half).await {
                    Ok(Some(payload)) => match codec::decode_request(&payload, format) {
                        Ok(req) => {
                            if cmd_tx.send(req).await.is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    },
                    Ok(None) | Err(_) => break,
                }
            }
        });

        let writer_handle = tokio::spawn(async move {
            while let Some(resp) = out_rx.recv().await {
                let Ok(bytes) = codec::encode_response(&resp, format) else {
                    break;
                };
                if codec::write_frame(&mut write_half, &bytes).await.is_err() {
                    break;
                }
            }
        });

        let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut remote_poll = tokio::time::interval(REMOTE_POLL_INTERVAL);
        remote_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut has_remote_partition = false;

        loop {
            let notified = notifier.as_ref().map(|n| n.notified());
            tokio::pin!(notified);
            if let Some(n) = notified.as_mut().as_pin_mut() {
                n.enable();
            }

            if credits > 0 && pending_batch.is_none() {
                if let Some(err) = check_auth_still_valid(
                    &self.state,
                    &effective_identity,
                    effective_verified_jwt.as_ref(),
                ) {
                    let _ = try_send_or_break(&out_tx, sqlstate_error(sub_seq, "28000", err));
                    break;
                }

                if partition_filter.is_none()
                    && let Some(buf) = &stream_buffer
                    && let Some(tails) = buf.partition_tails_if_changed(&mut tails_version)
                {
                    for (p, _tail) in tails {
                        cursors.entry(p).or_insert_with(|| {
                            if is_committed_mode {
                                self.state.offset_store.get_offset(
                                    database_id,
                                    tenant_id,
                                    stream_name,
                                    group_name,
                                    p,
                                )
                            } else {
                                parsed_start.unwrap_or(CdcOffset::ZERO)
                            }
                        });
                    }
                }
                let offset_slice: Vec<(u32, CdcOffset)> =
                    cursors.iter().map(|(&p, &o)| (p, o)).collect();
                let params = ConsumeParams {
                    database_id,
                    tenant_id,
                    stream_name,
                    group_name,
                    partition: partition_filter,
                    limit: batch_limit,
                };
                let drain =
                    match consume_local_with_offsets(&self.state, &params, Some(&offset_slice)) {
                        Ok(res) => Ok(res.events),
                        Err(ConsumeError::OffsetOutOfRange { .. }) => {
                            let mut resp = sqlstate_error(sub_seq, "22023", "cursor out of range");
                            resp.command = Some("RESET_REQUIRED".into());
                            let _ = try_send_or_break(&out_tx, resp);
                            break;
                        }
                        Err(ConsumeError::RemotePartition { leader_node, .. }) => {
                            has_remote_partition = true;
                            consume_remote(&self.state, &params, leader_node)
                                .await
                                .map(|res| res.events)
                        }
                        Err(e) => Err(e),
                    };

                if let Ok(events) = drain {
                    let had_full_batch = events.len() == batch_limit;
                    for ev in &events {
                        let entry = cursors.entry(ev.partition).or_insert(CdcOffset::ZERO);
                        if ev.position() > *entry {
                            *entry = ev.position();
                        }
                    }
                    let mut deliverable = Vec::with_capacity(events.len());
                    for ev in events {
                        if let Some(ev) = filter_cdc_event_rls(
                            &self.state.rls,
                            tenant_id,
                            &auth_context,
                            &crs,
                            &ev,
                        ) {
                            deliverable.push(ev);
                        }
                    }
                    scope.retain_deliverable(&self.state.redaction, &mut deliverable);

                    if !deliverable.is_empty() {
                        let resp = build_change_batch_response(sub_seq, &deliverable);
                        credits = credits.saturating_sub(1);
                        match out_tx.try_send(resp) {
                            Ok(()) => continue,
                            Err(mpsc::error::TrySendError::Full(batch)) => {
                                pending_batch = Some(batch);
                            }
                            Err(mpsc::error::TrySendError::Closed(_)) => break,
                        }
                    } else if had_full_batch {
                        continue;
                    }
                }
            }

            let ack_ctx = AckCtx {
                state: &self.state,
                identity: &effective_identity,
                verified_jwt: effective_verified_jwt.as_ref(),
                database_id,
                tenant_id,
                stream_name,
                group_name,
                partition_filter,
            };
            tokio::select! {
                biased;
                _ = session_ended(&mut self.binding) => break,
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    match cmd.op {
                        OpCode::AckChangeStream => {
                            match handle_ack_change_stream(&ack_ctx, cmd.seq, &cmd.fields).await {
                                AckOutcome::Committed { credits: add, resp } => {
                                    credits = credits.saturating_add(add).min(MAX_PUSH_CREDITS);
                                    if !try_send_or_break(&out_tx, resp) {
                                        break;
                                    }
                                }
                                AckOutcome::Rejected(resp) => {
                                    if !try_send_or_break(&out_tx, resp) {
                                        break;
                                    }
                                }
                                AckOutcome::AuthRevoked(resp) => {
                                    let _ = try_send_or_break(&out_tx, resp);
                                    break;
                                }
                            }
                        }
                        OpCode::UnsubscribeChangeStream => {
                            let _ = try_send_or_break(&out_tx, NativeResponse::ok(sub_seq));
                            break;
                        }
                        OpCode::Ping => {
                            if !try_send_or_break(&out_tx, NativeResponse::ok(cmd.seq)) {
                                break;
                            }
                        }
                        other => {
                            let err = sqlstate_error(
                                cmd.seq,
                                "0A000",
                                format!("opcode {other:?} not permitted during active SubscribeChangeStream"),
                            );
                            if !try_send_or_break(&out_tx, err) {
                                break;
                            }
                        }
                    }
                }
                permit = out_tx.reserve(), if pending_batch.is_some() => {
                    let Ok(permit) = permit else { break };
                    if let Some(batch) = pending_batch.take() {
                        permit.send(batch);
                    }
                }
                _ = async {
                    if let Some(n) = notified.as_pin_mut() {
                        n.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if credits > 0 && pending_batch.is_none() => {}
                _ = remote_poll.tick(), if credits > 0 && pending_batch.is_none() && has_remote_partition => {}
                _ = heartbeat.tick() => {
                    if let Some(err) = check_auth_still_valid(
                        &self.state,
                        &effective_identity,
                        effective_verified_jwt.as_ref(),
                    ) {
                        let _ = try_send_or_break(&out_tx, sqlstate_error(sub_seq, "28000", err));
                        break;
                    }
                    let mut hb = NativeResponse::ok(sub_seq);
                    hb.status = ResponseStatus::Partial;
                    hb.command = Some("HEARTBEAT".into());
                    if !try_send_or_break(&out_tx, hb) {
                        break;
                    }
                }
            }
        }

        drop(out_tx);
        reader_handle.abort();
        let _ = writer_handle.await;
        Ok(())
    }
}
