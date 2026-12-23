// SPDX-License-Identifier: BUSL-1.1

//! Publish committed messages to durable topics.
//!
//! A publication is a Raft entry of the data group that owns the topic's home
//! vShard, on a one-node cluster too. Every replica appends it at apply (see
//! [`super::apply`]), so a home change loses no message and a consumer reads
//! from any replica.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::control::state::SharedState;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use crate::event::topic::types::PublishOrigin;
use crate::types::DatabaseId;

/// Publish a message to a durable topic.
///
/// Returns the persistent sequence number the topic assigned.
pub async fn publish_to_topic(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    topic_name: &str,
    payload: &str,
) -> Result<u64, PublishError> {
    publish(state, database_id, tenant_id, topic_name, payload, None).await
}

/// Publish a committed transaction's message, named by its `origin`. A topic
/// that already holds a message of that origin appends nothing, so a message
/// delivered again after a lease move reaches the topic once.
pub async fn publish_committed(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    topic_name: &str,
    payload: &str,
    origin: PublishOrigin,
) -> Result<(), PublishError> {
    publish(
        state,
        database_id,
        tenant_id,
        topic_name,
        payload,
        Some(origin),
    )
    .await
    .map(|_| ())
}

/// Publish one message. Returns the sequence the topic assigned, `0` for a
/// message of an `origin` the topic already holds.
async fn publish(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    topic_name: &str,
    payload: &str,
    origin: Option<PublishOrigin>,
) -> Result<u64, PublishError> {
    state
        .ep_topic_registry
        .get(database_id, tenant_id, topic_name)
        .ok_or_else(|| PublishError::TopicNotFound(topic_name.to_string()))?;

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let proposer = state
        .async_raft_proposer()
        .map_err(|error| PublishError::Persistence(error.to_string()))?;
    publish_replicated(
        state,
        proposer,
        ReplicatedEntry::new(
            tenant_id,
            database_id.as_u64(),
            topic_vshard(database_id, topic_name),
            ReplicatedWrite::TopicPublish {
                topic: topic_name.to_owned(),
                payload: payload.to_owned(),
                event_time: now_ms,
                origin,
            },
        ),
        topic_name,
    )
    .await
}

/// Propose a publication to the home vShard's data group, and return the
/// sequence this node's apply assigned it. Every replica assigns the same.
async fn publish_replicated(
    state: &SharedState,
    proposer: &Arc<crate::control::wal_replication::AsyncRaftProposer>,
    entry: ReplicatedEntry,
    topic_name: &str,
) -> Result<u64, PublishError> {
    let payload = crate::control::wal_replication::propose_replicated_entry(
        state,
        proposer,
        entry,
        crate::control::server::shared::session::StatementDeadline::of_statement(state)
            .tokio_instant(),
    )
    .await
    .map_err(|error| propose_error(error, topic_name))?
    .payload;
    zerompk::from_msgpack::<u64>(&payload)
        .map_err(|error| PublishError::Persistence(format!("publish result: {error}")))
}

/// The publish error for a failed propose.
///
/// A leader's write gate answers through the propose path, so a refusal
/// reaches this node as `Error::RemoteTyped` with the public code of its class,
/// never as the gate's own variant. The rule is the one
/// `propose_replicated_entry` applies: only an unclassified failure loses its
/// type. A classified error keeps its code and SQLSTATE.
fn propose_error(error: crate::Error, topic_name: &str) -> PublishError {
    match error {
        crate::Error::UndefinedObject { kind: "topic", .. } => {
            PublishError::TopicNotFound(topic_name.to_string())
        }
        unclassified if crate::error_classify::is_unclassified_failure(&unclassified) => {
            PublishError::Persistence(unclassified.to_string())
        }
        classified => PublishError::Refused(Box::new(classified)),
    }
}

/// The home vShard of a topic.
pub fn topic_vshard(database_id: DatabaseId, topic_name: &str) -> u32 {
    nodedb_cluster::routing::vshard_for_collection(nodedb_types::CollectionKey::from_bare(
        database_id,
        topic_name,
    ))
}

#[derive(Debug)]
pub enum PublishError {
    TopicNotFound(String),
    /// The durable catalog cannot be read or committed, or the replicated
    /// publication did not commit.
    Persistence(String),
    /// The propose answered with a classified error, such as a write gate's
    /// refusal. It keeps its class, so the client gets its SQLSTATE.
    Refused(Box<crate::Error>),
}

impl std::fmt::Display for PublishError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TopicNotFound(topic) => write!(f, "topic '{topic}' does not exist"),
            Self::Persistence(error) => write!(f, "topic persistence error: {error}"),
            Self::Refused(error) => write!(f, "{error}"),
        }
    }
}

#[cfg(test)]
#[path = "publish_tests.rs"]
mod tests;
