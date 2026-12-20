// SPDX-License-Identifier: BUSL-1.1

//! Cancel-safe, deadlock-free server push loop for `OpCode::SubscribeChangeStream`.
//!
//! Splits the connection stream via `tokio::io::split` into dedicated reader
//! and writer tasks so `codec::read_frame` is never cancelled mid-frame and
//! outbound push batches cannot head-of-line block inbound `AckChangeStream`
//! or `UnsubscribeChangeStream` frames.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::mpsc;

use nodedb_types::protocol::{
    NativeRequest, NativeResponse, OpCode, RequestFields, ResponseStatus,
};

use super::NativeSession;
use super::change_stream_encode::{
    build_change_batch_response, check_auth_still_valid, write_single_response,
};
use super::codec::{self, FrameFormat};
use crate::control::security::sessions::session_ended;
use crate::control::server::native::sqlstate_code::sqlstate_error;
use crate::control::server::shared::ddl::neutral::change_read_gate::gate_change_stream_target_allowing_rls;
use crate::control::server::shared::ddl::neutral::consumer_group::propose_commit_offsets;
use crate::control::state::SharedState;
use crate::event::cdc::CdcSubscriberScope;
use crate::event::cdc::consume::{
    ConsumeError, ConsumeParams, consume_local_with_offsets, consume_remote,
};
use crate::event::cdc::consumer_group::PartitionOffset;
use crate::event::cdc::offset::CdcOffset;
use crate::event::cdc::rls::cdc_event_passes_rls;
use crate::types::{DatabaseId, TenantId};

const DEFAULT_CREDITS: u32 = 16;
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

        let Some(stream_name) = fields.stream_name.as_deref().filter(|s| !s.is_empty()) else {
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

        let (effective_identity, effective_verified_jwt) = match fields.request_auth.as_deref() {
            Some(token) => match super::request_auth::resolve_frame_request_auth(
                &self.state,
                &base_identity,
                database_id,
                sub_seq,
                token,
            )
            .await
            {
                Ok((id, jwt, _sid)) => (id, Some(jwt)),
                Err(err_resp) => {
                    write_single_response(&mut self.stream, &err_resp, format).await;
                    return Ok(());
                }
            },
            None => (base_identity, None),
        };

        let tenant_id = effective_identity.tenant_id.as_u64();
        let auth_context = crate::control::security::auth_context::AuthContext::from_identity(
            &effective_identity,
            self.peer_addr.to_string(),
        );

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

        let mut scope = CdcSubscriberScope::new(TenantId::new(tenant_id), roles);
        let batch_limit = fields
            .limit
            .map(|n| (n as usize).clamp(1, 1024))
            .unwrap_or(DEFAULT_BATCH_LIMIT);
        let mut credits: u32 = fields.credits.unwrap_or(DEFAULT_CREDITS);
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
        // Ensure the stream buffer exists BEFORE reading initial tails or
        // registering `notified()`, otherwise subscribing before the first
        // write leaves `notifier == None` and blocks forever on `pending()`.
        let stream_buffer = self
            .state
            .stream_registry
            .get(database_id, tenant_id, stream_name)
            .map(|def| {
                self.state.cdc_router.ensure_buffer(
                    database_id,
                    tenant_id,
                    stream_name,
                    &def.retention,
                )
            })
            .or_else(|| {
                self.state
                    .cdc_router
                    .get_buffer(database_id, tenant_id, stream_name)
            });

        let is_committed_mode = parsed_start.is_none() && start_token == "committed";
        if let Some(p) = partition_filter {
            let initial_offset = match parsed_start {
                Some(off) => off,
                None if start_token == "earliest" => CdcOffset::ZERO,
                None if start_token == "latest" => stream_buffer
                    .as_ref()
                    .and_then(|b| b.partition_tails().get(&p).copied())
                    .unwrap_or(CdcOffset::ZERO),
                None => self.state.offset_store.get_offset(
                    database_id,
                    tenant_id,
                    stream_name,
                    group_name,
                    p,
                ),
            };
            cursors.insert(p, initial_offset);
        } else {
            if is_committed_mode {
                for po in self.state.offset_store.get_all_offsets(
                    database_id,
                    tenant_id,
                    stream_name,
                    group_name,
                ) {
                    cursors.insert(po.partition_id, po.committed_offset);
                }
            }
            if let Some(buf) = &stream_buffer {
                for (p, tail) in buf.partition_tails() {
                    cursors.entry(p).or_insert_with(|| match parsed_start {
                        Some(off) => off,
                        None if start_token == "latest" => tail,
                        None if start_token == "earliest" => CdcOffset::ZERO,
                        None => self.state.offset_store.get_offset(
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

        let notifier = stream_buffer.as_ref().map(|b| b.notifier());

        let (mut read_half, mut write_half) = tokio::io::split(self.stream);
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<NativeRequest>(16);
        let (out_tx, mut out_rx) = mpsc::channel::<NativeResponse>(32);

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

            if credits > 0 {
                if let Some(err) = check_auth_still_valid(
                    &self.state,
                    &effective_identity,
                    effective_verified_jwt.as_ref(),
                ) {
                    let _ = out_tx.send(sqlstate_error(sub_seq, "28000", err)).await;
                    break;
                }

                if partition_filter.is_none()
                    && let Some(buf) = &stream_buffer
                {
                    for (p, _tail) in buf.partition_tails() {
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
                            let _ = out_tx.send(resp).await;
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
                        if cdc_event_passes_rls(&self.state.rls, tenant_id, &auth_context, &ev) {
                            deliverable.push(ev);
                        }
                    }
                    scope.retain_deliverable(&self.state.redaction, &mut deliverable);

                    if !deliverable.is_empty() {
                        let resp = build_change_batch_response(sub_seq, &deliverable);
                        credits = credits.saturating_sub(1);
                        if out_tx.send(resp).await.is_err() {
                            break;
                        }
                        continue;
                    }
                    if had_full_batch {
                        continue;
                    }
                }
            }

            tokio::select! {
                biased;
                _ = session_ended(&mut self.binding) => break,
                cmd = cmd_rx.recv() => {
                    let Some(cmd) = cmd else { break };
                    match cmd.op {
                        OpCode::AckChangeStream => {
                            let ack_seq = cmd.seq;
                            let (ack_part, ack_off, add_credits) = match &cmd.fields {
                                RequestFields::Text(tf) => (
                                    tf.partition.unwrap_or(0),
                                    tf.cursor.as_deref(),
                                    tf.credits.unwrap_or(1),
                                ),
                                _ => (0, None, 1),
                            };
                            let Some(offset_str) = ack_off.and_then(|b| std::str::from_utf8(b).ok()) else {
                                let _ = out_tx.send(sqlstate_error(ack_seq, "22023", "missing or invalid cursor offset")).await;
                                continue;
                            };
                            let Ok(offset) = offset_str.parse::<CdcOffset>() else {
                                let _ = out_tx.send(sqlstate_error(ack_seq, "22023", "invalid offset token")).await;
                                continue;
                            };
                            let lock = self.state.group_registry.lifecycle_lock(
                                database_id,
                                tenant_id,
                                stream_name,
                                group_name,
                            );
                            let _guard = lock.lock().await;
                            let Some(def) = self.state.group_registry.get(database_id, tenant_id, stream_name, group_name) else {
                                let _ = out_tx.send(sqlstate_error(ack_seq, "42704", "consumer group not found")).await;
                                continue;
                            };
                            let commit_res = propose_commit_offsets(
                                &self.state,
                                &def,
                                vec![PartitionOffset { partition_id: ack_part, committed_offset: offset }],
                            )
                            .await;
                            drop(_guard);
                            match commit_res {
                                Ok(()) => {
                                    credits = credits.saturating_add(add_credits);
                                    let _ = out_tx.send(NativeResponse::ok(ack_seq)).await;
                                }
                                Err(err) => {
                                    let _ = out_tx.send(sqlstate_error(ack_seq, &err.sqlstate, err.message)).await;
                                }
                            }
                        }
                        OpCode::UnsubscribeChangeStream => {
                            let _ = out_tx.send(NativeResponse::ok(sub_seq)).await;
                            break;
                        }
                        OpCode::Ping => {
                            let _ = out_tx.send(NativeResponse::ok(cmd.seq)).await;
                        }
                        other => {
                            let _ = out_tx
                                .send(sqlstate_error(
                                    cmd.seq,
                                    "0A000",
                                    format!("opcode {other:?} not permitted during active SubscribeChangeStream"),
                                ))
                                .await;
                        }
                    }
                }
                _ = async {
                    if let Some(n) = notified.as_pin_mut() {
                        n.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                }, if credits > 0 => {}
                _ = remote_poll.tick(), if credits > 0 && has_remote_partition => {}
                _ = heartbeat.tick() => {
                    if let Some(err) = check_auth_still_valid(
                        &self.state,
                        &effective_identity,
                        effective_verified_jwt.as_ref(),
                    ) {
                        let _ = out_tx.send(sqlstate_error(sub_seq, "28000", err)).await;
                        break;
                    }
                    let mut hb = NativeResponse::ok(sub_seq);
                    hb.status = ResponseStatus::Partial;
                    hb.command = Some("HEARTBEAT".into());
                    if out_tx.send(hb).await.is_err() {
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
