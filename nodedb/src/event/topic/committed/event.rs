// SPDX-License-Identifier: BUSL-1.1

//! The events that carry a committed transaction's `PUBLISH TO` messages.
//!
//! A redo record carries its messages in record order. The install emits one
//! [`WriteOp::Publish`] event per message, and WAL catch-up rebuilds the same
//! events from the same record. Each event holds the message with its ordinal
//! in the record, so every replica names the message alike.

use std::sync::Arc;

use tracing::warn;

use crate::event::types::{RecordPosition, RowId, WriteEvent, WriteOp};
use crate::event::wal_replay_scope::ReplayScope;
use crate::wal::RedoPublish;

/// The event stream a topic's committed publishes name. A collection name
/// holds no `:`, so no row write shares it.
pub fn publish_stream(topic: &str) -> String {
    format!("topic:{topic}")
}

/// One message of a committed record, with its zero-based position among the
/// record's messages.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct CommittedPublish {
    pub ordinal: u32,
    pub publish: RedoPublish,
}

/// The `new_value` of the publish event for the record's `ordinal`-th message.
pub fn encode_publish(ordinal: u32, publish: &RedoPublish) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&CommittedPublish {
        ordinal,
        publish: publish.clone(),
    })
    .map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("committed publish encode: {error}"),
    })
}

pub(super) fn decode_publish(bytes: &[u8]) -> crate::Result<CommittedPublish> {
    zerompk::from_msgpack(bytes).map_err(|error| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("committed publish decode: {error}"),
    })
}

/// The publish events WAL catch-up rebuilds from one redo record, in record
/// order, as the install emitted them. Each takes the next `sequence`.
pub(crate) fn replayed_publish_events(
    publishes: &[RedoPublish],
    scope: &ReplayScope,
    sequence: &mut u64,
) -> Vec<WriteEvent> {
    let mut events = Vec::with_capacity(publishes.len());
    for (ordinal, publish) in (0u32..).zip(publishes) {
        let value = match encode_publish(ordinal, publish) {
            Ok(value) => value,
            Err(error) => {
                warn!(
                    lsn = scope.lsn.as_u64(),
                    topic = %publish.topic,
                    error = %error,
                    "WAL replay: a committed publish did not encode; no event rebuilt"
                );
                continue;
            }
        };
        *sequence += 1;
        events.push(WriteEvent {
            sequence: *sequence,
            collection: Arc::from(publish_stream(&publish.topic)),
            op: WriteOp::Publish,
            row_id: RowId::Batch,
            lsn: scope.lsn,
            record: Some(RecordPosition::first(scope.lsn)),
            database_id: scope.database_id,
            tenant_id: scope.tenant_id,
            vshard_id: scope.vshard_id,
            source: scope.sources.other,
            new_value: Some(Arc::from(value)),
            old_value: None,
            system_time_ms: None,
            valid_time_ms: None,
            valid_interval: None,
            user_id: None,
            statement_digest: None,
            commit_hlc: scope.commit_hlc,
            image_fault: None,
            crdt_bytes: Vec::new(),
        });
    }
    events
}

#[cfg(test)]
#[path = "event_tests.rs"]
pub(super) mod tests;
