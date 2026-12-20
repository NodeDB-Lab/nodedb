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
use super::connection::NativeConnection;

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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeEvent {
    pub offset: String,
    pub partition: u32,
    pub op: String,
    pub collection: String,
    pub key: String,
    pub old_value: Option<String>,
    pub new_value: Option<String>,
    pub timestamp_ms: u64,
}

/// A batch of change events emitted in a single `CHANGE_BATCH` frame.
#[derive(Debug, Clone, PartialEq, Eq)]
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
            return Err(NodeDbError::internal(
                "server does not advertise CAP_CHANGE_STREAM_PUSH",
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
    /// as a typed error. Returns `Ok(None)` after clean unsubscribe or EOF.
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
                return Ok(None);
            };
            match decode_sub_frame(resp, self.sub_seq)? {
                SubFrame::Batch(batch) => return Ok(Some(batch)),
                SubFrame::Heartbeat => continue,
                SubFrame::Terminal => {
                    self.closed = true;
                    return Ok(None);
                }
            }
        }
    }

    /// Acknowledge a processed offset and replenish push credits.
    ///
    /// Any interleaved `CHANGE_BATCH` frames arriving before the `ack` reply
    /// are buffered internally and returned by subsequent `next_batch()` calls.
    pub async fn ack(&mut self, partition: u32, offset: &str) -> NodeDbResult<()> {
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
                return Err(NodeDbError::internal("connection closed before ack reply"));
            };
            if resp.seq == ack_seq {
                if resp.status == ResponseStatus::Error {
                    let msg = resp
                        .error
                        .map(|e| e.message)
                        .unwrap_or_else(|| "ack failed".into());
                    return Err(NodeDbError::internal(msg));
                }
                return Ok(());
            }
            if resp.seq == self.sub_seq {
                match decode_sub_frame(resp, self.sub_seq)? {
                    SubFrame::Batch(batch) => self.buffered.push_back(batch),
                    SubFrame::Heartbeat => continue,
                    SubFrame::Terminal => {
                        self.closed = true;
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

fn decode_sub_frame(resp: NativeResponse, sub_seq: u64) -> NodeDbResult<SubFrame> {
    if resp.seq != sub_seq {
        return Ok(SubFrame::Heartbeat);
    }
    if resp.status == ResponseStatus::Error {
        if resp.command.as_deref() == Some("RESET_REQUIRED") {
            let msg = resp
                .error
                .map(|e| e.message)
                .unwrap_or_else(|| "RESET_REQUIRED".into());
            return Err(NodeDbError::internal(format!("RESET_REQUIRED: {msg}")));
        }
        let msg = resp
            .error
            .map(|e| e.message)
            .unwrap_or_else(|| "change stream error".into());
        return Err(NodeDbError::internal(msg));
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
        events.push(ChangeEvent {
            offset: value_to_string(&row[0]).unwrap_or_default(),
            partition: value_to_u64(&row[1]) as u32,
            op: value_to_string(&row[2]).unwrap_or_default(),
            collection: value_to_string(&row[3]).unwrap_or_default(),
            key: value_to_string(&row[4]).unwrap_or_default(),
            old_value: value_to_string(&row[5]),
            new_value: value_to_string(&row[6]),
            timestamp_ms: value_to_u64(&row[7]),
        });
    }
    Ok(SubFrame::Batch(ChangeEventBatch { events }))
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
