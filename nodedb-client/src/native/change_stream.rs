// SPDX-License-Identifier: Apache-2.0

//! Dedicated push change stream subscription client for the native protocol.
//!
//! Each subscription dials a dedicated [`NativeConnection`] (bypassing
//! [`super::pool::Pool`]'s semaphore) so long-lived streams never starve normal
//! RPCs. Interleaved `CHANGE_BATCH` frames arriving while waiting for an
//! `AckChangeStream` reply are buffered in an internal `VecDeque` so zero
//! events are lost.

use std::collections::VecDeque;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::{
    CAP_CHANGE_STREAM_PUSH, NativeRequest, NativeResponse, OpCode, RequestFields, ResponseStatus,
    TextFields,
};

use super::client::NativeClient;
use super::connection::{NativeConnection, check_error};

const MAX_BUFFERED_BATCHES: usize = 64;

/// Parameters for opening a push change stream subscription.
#[derive(Debug, Clone)]
pub struct ChangeStreamRequest {
    pub stream_name: String,
    pub consumer_group: String,
    /// Starting offset token (`"committed"`, `"latest"`, `"earliest"`, or an
    /// explicit cursor token).
    pub start_offset: Option<String>,
    /// Maximum events per pushed batch.
    pub batch_size: Option<u32>,
    /// Initial in-flight batch credit count.
    pub credits: Option<u32>,
    /// Optional single-partition filter.
    pub partition: Option<u32>,
}

/// A single decoded change event delivered over a push subscription.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeEvent {
    pub offset: String,
    pub partition: u32,
    pub op: String,
    pub collection: String,
    pub key: String,
    pub old_value: Option<nodedb_types::Value>,
    pub new_value: Option<nodedb_types::Value>,
    pub timestamp_ms: u64,
}

/// A batch of change events emitted in a single `CHANGE_BATCH` frame.
#[derive(Debug, Clone, PartialEq)]
pub struct ChangeEventBatch {
    pub events: Vec<ChangeEvent>,
}

/// Active push change stream subscription bound to a dedicated connection.
///
/// On transport error, callers may reconnect by opening a new subscription
/// with `start_offset = Some("committed".into())` to resume strictly after
/// the last replicated `ack`.
pub struct ChangeStreamSubscription {
    conn: NativeConnection,
    sub_seq: u64,
    buffered: VecDeque<ChangeEventBatch>,
    closed: bool,
}

impl NativeClient {
    /// Open a push change stream subscription on a dedicated connection.
    pub async fn subscribe_change_stream(
        &self,
        req: ChangeStreamRequest,
    ) -> NodeDbResult<ChangeStreamSubscription> {
        self.subscribe_change_stream_with_request_auth(req, None)
            .await
    }

    /// Open a push change stream subscription with an optional per-request
    /// actor JWT (`FID_REQUEST_AUTH = 99`).
    pub async fn subscribe_change_stream_with_request_auth(
        &self,
        req: ChangeStreamRequest,
        request_auth: Option<&str>,
    ) -> NodeDbResult<ChangeStreamSubscription> {
        let mut conn = self.pool.dial_dedicated().await?;
        if (conn.capabilities & CAP_CHANGE_STREAM_PUSH) == 0 {
            return Err(NodeDbError::bad_request(
                "unsupported feature (0A000): server does not advertise CAP_CHANGE_STREAM_PUSH",
            ));
        }

        let seq = conn.next_seq();
        let wire_req = NativeRequest {
            seq,
            op: OpCode::SubscribeChangeStream,
            fields: RequestFields::Text(TextFields {
                stream_name: Some(req.stream_name),
                consumer_group: Some(req.consumer_group),
                cursor: req.start_offset.map(String::into_bytes),
                limit: req.batch_size.map(u64::from),
                credits: req.credits,
                partition: req.partition,
                request_auth: request_auth.map(str::to_owned),
                ..Default::default()
            }),
        };
        conn.write_request(&wire_req).await?;

        let Some(resp) = conn.read_response().await? else {
            return Err(NodeDbError::sync_connection_failed(
                "connection closed before SUBSCRIBED frame",
            ));
        };
        check_error(&resp)?;
        if resp.seq != seq
            || resp.status != ResponseStatus::Partial
            || resp.command.as_deref() != Some("SUBSCRIBED")
        {
            return Err(NodeDbError::internal(
                "expected SUBSCRIBED acknowledgement frame",
            ));
        }

        Ok(ChangeStreamSubscription {
            conn,
            sub_seq: seq,
            buffered: VecDeque::new(),
            closed: false,
        })
    }
}

impl ChangeStreamSubscription {
    /// Receive the next batch of change events.
    ///
    /// Transparently skips `HEARTBEAT` frames and surfaces `RESET_REQUIRED`
    /// or unexpected EOF as typed errors. Returns `Ok(None)` only after clean
    /// unsubscribe/terminal completion.
    pub async fn next_batch(&mut self) -> NodeDbResult<Option<ChangeEventBatch>> {
        if let Some(batch) = self.buffered.pop_front() {
            return Ok(Some(batch));
        }
        if self.closed {
            return Ok(None);
        }

        loop {
            let Some(resp) = self.conn.read_response().await? else {
                self.closed = true;
                return Err(NodeDbError::sync_connection_failed(
                    "change stream connection closed unexpectedly",
                ));
            };
            match decode_sub_frame(resp, self.sub_seq) {
                Ok(SubFrame::Batch(batch)) => return Ok(Some(batch)),
                Ok(SubFrame::Heartbeat) => continue,
                Ok(SubFrame::Terminal) => {
                    self.closed = true;
                    return Ok(None);
                }
                Err(e) => {
                    self.closed = true;
                    return Err(e);
                }
            }
        }
    }

    /// Acknowledge a processed offset and replenish push credits.
    ///
    /// Any interleaved `CHANGE_BATCH` frames arriving before the `ack` reply
    /// are buffered internally and returned by subsequent `next_batch()` calls.
    pub async fn ack(&mut self, partition: u32, offset: &str) -> NodeDbResult<()> {
        if self.closed {
            return Err(NodeDbError::sync_connection_failed(
                "change stream subscription is closed",
            ));
        }
        let ack_seq = self.conn.next_seq();
        let req = NativeRequest {
            seq: ack_seq,
            op: OpCode::AckChangeStream,
            fields: RequestFields::Text(TextFields {
                partition: Some(partition),
                cursor: Some(offset.as_bytes().to_vec()),
                credits: Some(1),
                ..Default::default()
            }),
        };
        self.conn.write_request(&req).await?;

        loop {
            let Some(resp) = self.conn.read_response().await? else {
                self.closed = true;
                return Err(NodeDbError::sync_connection_failed(
                    "connection closed before ack reply",
                ));
            };
            if resp.seq == ack_seq {
                check_error(&resp)?;
                return Ok(());
            }
            if resp.status == ResponseStatus::Error {
                self.closed = true;
                return Err(decode_error_frame(resp));
            }
            if resp.seq == self.sub_seq {
                match decode_sub_frame(resp, self.sub_seq) {
                    Ok(SubFrame::Batch(batch)) => {
                        if self.buffered.len() >= MAX_BUFFERED_BATCHES {
                            self.closed = true;
                            return Err(NodeDbError::internal(
                                "change stream client buffer exceeded MAX_BUFFERED_BATCHES",
                            ));
                        }
                        self.buffered.push_back(batch);
                    }
                    Ok(SubFrame::Heartbeat) => continue,
                    Ok(SubFrame::Terminal) => {
                        self.closed = true;
                    }
                    Err(e) => {
                        self.closed = true;
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Cleanly unsubscribe and close the dedicated connection.
    pub async fn unsubscribe(mut self) -> NodeDbResult<()> {
        if self.closed {
            return Ok(());
        }
        let seq = self.conn.next_seq();
        let req = NativeRequest {
            seq,
            op: OpCode::UnsubscribeChangeStream,
            fields: RequestFields::Text(TextFields::default()),
        };
        let _ = self.conn.write_request(&req).await;
        self.closed = true;
        Ok(())
    }
}

enum SubFrame {
    Batch(ChangeEventBatch),
    Heartbeat,
    Terminal,
}

fn decode_error_frame(resp: NativeResponse) -> NodeDbError {
    if resp.command.as_deref() == Some("RESET_REQUIRED") {
        let msg = resp
            .error
            .map(|e| e.message)
            .unwrap_or_else(|| "RESET_REQUIRED".into());
        return NodeDbError::internal(format!("RESET_REQUIRED: {msg}"));
    }
    match check_error(&resp) {
        Err(e) => e,
        Ok(()) => NodeDbError::internal("change stream error"),
    }
}

fn decode_sub_frame(resp: NativeResponse, sub_seq: u64) -> NodeDbResult<SubFrame> {
    if resp.status == ResponseStatus::Error {
        return Err(decode_error_frame(resp));
    }
    if resp.seq != sub_seq {
        return Ok(SubFrame::Heartbeat);
    }
    if resp.status == ResponseStatus::Ok {
        return Ok(SubFrame::Terminal);
    }
    if resp.command.as_deref() == Some("HEARTBEAT") {
        return Ok(SubFrame::Heartbeat);
    }
    let rows = resp.rows.unwrap_or_default();
    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() < 8 {
            continue;
        }
        let mut cells = row.into_iter();
        let offset = cells
            .next()
            .and_then(|v| value_to_string(&v))
            .unwrap_or_default();
        let partition = cells.next().map(|v| value_to_u64(&v) as u32).unwrap_or(0);
        let op = cells
            .next()
            .and_then(|v| value_to_string(&v))
            .unwrap_or_default();
        let collection = cells
            .next()
            .and_then(|v| value_to_string(&v))
            .unwrap_or_default();
        let key = cells
            .next()
            .and_then(|v| value_to_string(&v))
            .unwrap_or_default();
        let old_value = cells.next().and_then(value_to_opt);
        let new_value = cells.next().and_then(value_to_opt);
        let timestamp_ms = cells.next().map(|v| value_to_u64(&v)).unwrap_or(0);
        events.push(ChangeEvent {
            offset,
            partition,
            op,
            collection,
            key,
            old_value,
            new_value,
            timestamp_ms,
        });
    }
    Ok(SubFrame::Batch(ChangeEventBatch { events }))
}

fn value_to_opt(v: nodedb_types::Value) -> Option<nodedb_types::Value> {
    match v {
        nodedb_types::Value::Null => None,
        other => Some(other),
    }
}

fn value_to_string(v: &nodedb_types::Value) -> Option<String> {
    match v {
        nodedb_types::Value::String(s) => Some(s.clone()),
        nodedb_types::Value::Null => None,
        other => Some(format!("{other:?}")),
    }
}

fn value_to_u64(v: &nodedb_types::Value) -> u64 {
    match v {
        nodedb_types::Value::Integer(n) => (*n).max(0) as u64,
        _ => 0,
    }
}
