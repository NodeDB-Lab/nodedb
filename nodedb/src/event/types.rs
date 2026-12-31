// SPDX-License-Identifier: BUSL-1.1

//! Event types emitted by the Data Plane and consumed by the Event Plane.
//!
//! Events carry **full row data** (new_value + old_value) as `Arc<[u8]>` pointing
//! to the WAL payload buffer — zero-copy from WAL to event bus (refcount bump,
//! no memcpy). This is critical: because the Event Plane is asynchronous, a
//! lazy-fetch from live storage would read a stale or overwritten row if a
//! subsequent write landed between event emission and processing.

use std::sync::Arc;

use nodedb_types::{RowIdentity, Surrogate};
use sonic_rs;

use crate::types::{DatabaseId, Lsn, TenantId, VShardId};

/// The row an event names, as the client sees it.
///
/// A `Row` carries the same [`RowIdentity`] INSERT minted for the row: the
/// declared `PRIMARY KEY` value when the collection declares one, else the
/// decimal surrogate. The live emit path and WAL replay both build it from
/// that identity, never from a storage key.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RowId {
    /// A document, KV, or graph-node row.
    Row(RowIdentity),
    /// A write that names no single row: a KV batch op, a published message,
    /// or a timeseries row, which has no identity of its own. The event's
    /// record occurrence tells two such events of one record apart.
    Batch,
    /// A graph edge, named by its endpoints and label. Boxed so every
    /// event on the ring pays for one identity, not four strings.
    Edge(Box<EdgeRowId>),
    /// An idle heartbeat, which names no row.
    Heartbeat,
}

/// Text a [`RowId::Batch`] renders as.
const BATCH_ROW_ID: &str = "_batch";

/// A graph edge's `(src, label, dst)` identity with its composite text and
/// the endpoints' bound surrogates.
///
/// The text is what [`crate::event::graph_cdc::edge_row_id`] builds, rendered
/// once at construction so `as_str` allocates nothing. The surrogates are the
/// endpoints' cross-engine identity: the forward emit takes them from the
/// plan, and WAL replay from the record.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct EdgeRowId {
    src: String,
    label: String,
    dst: String,
    edge_id: String,
    src_surrogate: Surrogate,
    dst_surrogate: Surrogate,
    rendered: String,
}

/// The two endpoints of an edge: each user-visible id with its bound
/// surrogate. Input to [`RowId::edge`].
pub struct EdgeEndpoints<S> {
    pub src: S,
    pub src_surrogate: Surrogate,
    pub dst: S,
    pub dst_surrogate: Surrogate,
}

impl EdgeRowId {
    pub fn src(&self) -> &str {
        &self.src
    }

    pub fn label(&self) -> &str {
        &self.label
    }

    pub fn dst(&self) -> &str {
        &self.dst
    }

    /// Parallel edge identifier (`""` for default simple edges).
    pub fn edge_id(&self) -> &str {
        &self.edge_id
    }

    /// The source endpoint's bound surrogate.
    pub fn src_surrogate(&self) -> Surrogate {
        self.src_surrogate
    }

    /// The destination endpoint's bound surrogate.
    pub fn dst_surrogate(&self) -> Surrogate {
        self.dst_surrogate
    }

    /// The composite `src\u{1}label\u{1}dst` text (or with `\u{1}edge_id` when non-empty).
    pub fn as_str(&self) -> &str {
        &self.rendered
    }
}

impl RowId {
    /// Name a single row by its client identity.
    pub fn row(identity: RowIdentity) -> Self {
        Self::Row(identity)
    }

    /// Name a graph edge by its `(src, label, dst)` triple (`edge_id = ""`) and
    /// its endpoints' bound surrogates.
    pub fn edge<S: Into<String>>(endpoints: EdgeEndpoints<S>, label: impl Into<String>) -> Self {
        Self::edge_with_id(endpoints, label, "")
    }

    /// Name a graph edge including an explicit `edge_id`.
    pub fn edge_with_id<S: Into<String>>(
        endpoints: EdgeEndpoints<S>,
        label: impl Into<String>,
        edge_id: impl Into<String>,
    ) -> Self {
        let EdgeEndpoints {
            src,
            src_surrogate,
            dst,
            dst_surrogate,
        } = endpoints;
        let src = src.into();
        let label = label.into();
        let dst = dst.into();
        let edge_id = edge_id.into();
        let rendered = crate::event::graph_cdc::edge_row_id_with_id(&src, &label, &dst, &edge_id);
        Self::Edge(Box::new(EdgeRowId {
            src,
            label,
            dst,
            edge_id,
            src_surrogate,
            dst_surrogate,
            rendered,
        }))
    }

    /// The row id as text, without allocating.
    ///
    /// `Row` yields the identity text, `Batch` yields `"_batch"`, `Edge`
    /// yields the rendered composite, and `Heartbeat` yields `""`.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Row(identity) => identity.as_str(),
            Self::Batch => BATCH_ROW_ID,
            Self::Edge(edge) => edge.as_str(),
            Self::Heartbeat => "",
        }
    }
}

impl std::fmt::Display for RowId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A write event emitted by the Data Plane after a successful write.
///
/// Contains the full row data at the time of the write, serialized in the
/// same format as the WAL payload (MessagePack or Binary Tuple).
#[derive(Debug, Clone)]
pub struct WriteEvent {
    /// Monotonic sequence number per (core, collection). Used for ordering
    /// and deduplication. The Event Plane detects gaps and triggers WAL replay.
    pub sequence: u64,

    /// Which collection was written.
    pub collection: Arc<str>,

    /// Operation type.
    pub op: WriteOp,

    /// Primary key or document ID of the affected row(s).
    pub row_id: RowId,

    /// WAL LSN for this write. Enables replay from WAL on Event Plane restart.
    pub lsn: Lsn,

    /// The WAL record this event reproduces, when the write has one. WAL
    /// catch-up rebuilds the events of such a record, so the Event Plane names
    /// an event by its record position and row to deliver it once. `None` for
    /// a write the WAL does not carry: only its ring copy ever arrives.
    pub record: Option<RecordPosition>,

    /// Database context. Producers will propagate the selected database in the
    /// next CDC scoping slice; existing construction sites use `DEFAULT`.
    pub database_id: DatabaseId,

    /// Tenant context.
    pub tenant_id: TenantId,

    /// vShard that owns this data.
    pub vshard_id: VShardId,

    /// Whether this write was from a trigger side effect (prevents re-triggering).
    pub source: EventSource,

    /// The new row data at the time of the write.
    /// Present for INSERT and UPDATE operations.
    ///
    /// Ownership: points to the serialized payload (MessagePack or Binary Tuple).
    /// In future batches, this will be an `Arc<[u8]>` sub-slice of a frozen WAL
    /// slab. For now, it is a copied payload — zero-copy slab integration comes
    /// when the WAL slab allocator is wired into the event bus.
    pub new_value: Option<Arc<[u8]>>,

    /// The old row data before the write.
    /// Present for UPDATE and DELETE operations.
    pub old_value: Option<Arc<[u8]>>,

    /// `_ts_system` extracted from the new (or old, on delete) row payload.
    /// `None` for non-bitemporal collections, heartbeats, and bulk-summary
    /// events whose payload is intentionally absent.
    pub system_time_ms: Option<i64>,

    /// `_ts_valid_from` extracted from the new (or old, on delete) row
    /// payload. `None` under the same conditions as `system_time_ms`.
    pub valid_time_ms: Option<i64>,

    /// The stored valid interval `(valid_from_ms, valid_until_ms)` of the
    /// document version an insert or update wrote. `[i64::MIN, i64::MAX)`
    /// is all time.
    ///
    /// The Data Plane sets it from the version it stored. WAL replay sets
    /// it from the record's version stamp. CRDT sync to Lite sends it
    /// beside the post-image, because a document body holds no interval.
    /// `None` for a delete, a heartbeat, a bulk summary, and a write to an
    /// engine that keeps no interval apart from the row body.
    pub valid_interval: Option<(i64, i64)>,

    /// The authenticated user ID that originated this write, if available.
    ///
    /// Populated from `Request.user_id` for user-originated DML. `None` for
    /// trigger, CRDT sync, Raft follower, and deferred writes.
    pub user_id: Option<Arc<str>>,

    /// The SQL statement digest (plan digest) that produced this write, if available.
    ///
    /// Populated from `Request.statement_digest` (which reuses the plan digest
    /// already computed by nodedb-sql). `None` for non-user writes.
    pub statement_digest: Option<Arc<str>>,

    /// HLC wall time, in nanoseconds, at which the write committed, from
    /// `Request.commit_hlc`. It dates the write's CDC event on every path,
    /// including a write that has no WAL record of its own. `None` for an
    /// event rebuilt from a WAL record, which the record's commit HLC dates,
    /// and for a heartbeat.
    pub commit_hlc: Option<u64>,

    /// The row image the Data Plane could not render: a stored strict row
    /// that does not decode. The named image slot is `None`. Delivery
    /// dead-letters the event instead of running its side effects. `None`
    /// for every event whose images rendered.
    pub image_fault: Option<crate::event::image_fault::ImageFault>,

    /// Optional Loro CRDT update bytes for this write, carried from the Data
    /// Plane to the Event Plane and Control Plane without cross-plane locks.
    /// Empty for SQL-only and non-CRDT writes.
    pub crdt_bytes: Vec<u8>,
}

impl WriteEvent {
    /// The collection's bare catalog name.
    ///
    /// `collection` names the collection as storage keys it: the bare name in
    /// the default database, `{database_id}/{name}` in any other. Catalog
    /// registries (triggers, event definitions, change streams, shapes) key
    /// the bare name with the database beside it, so every lookup in one goes
    /// through this. A redaction policy keys the qualified name, so redaction
    /// reads `collection` as it is.
    ///
    /// The graph node-label stream is no stored collection. Its events carry
    /// the stream name bare in every database, so it is returned as it is.
    ///
    /// `None` when `collection` is not qualified for `database_id`: such an
    /// event names no catalog collection and routes to no registry.
    pub fn bare_collection(&self) -> Option<&str> {
        if self.collection.as_ref() == crate::event::graph_cdc::GRAPH_LABEL_STREAM {
            return Some(crate::event::graph_cdc::GRAPH_LABEL_STREAM);
        }
        nodedb_types::CollectionKey::from_qualified_str(self.database_id, &self.collection)
            .ok()
            .map(|key| key.name())
    }
}

/// Where an event sits in the WAL record it reproduces.
///
/// A record can write one row more than once (a transaction's redo). The
/// ring and WAL catch-up both number those events per row, in record order,
/// so each names the same event the same way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RecordPosition {
    /// LSN of the WAL record.
    pub lsn: Lsn,
    /// How many earlier events of the same record name the same row and the
    /// same kind of write (a delete, or an insert or update).
    pub occurrence: u32,
}

impl RecordPosition {
    /// The first event of record `lsn` on its row.
    pub fn first(lsn: Lsn) -> Self {
        Self { lsn, occurrence: 0 }
    }
}

/// The type of write operation that generated this event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteOp {
    /// Single row inserted.
    Insert,
    /// Single row updated (old_value + new_value both present).
    Update,
    /// Single row deleted (old_value present, new_value absent).
    Delete,
    /// Multiple rows inserted in a batch.
    BulkInsert { count: u32 },
    /// Multiple rows deleted in a batch.
    BulkDelete { count: u32 },
    /// Idle heartbeat: emitted by the Data Plane when no user writes occur
    /// for >1 second. Carries the current LSN and wall-clock timestamp.
    /// Advances partition watermarks without triggering CDC/triggers/MVs.
    Heartbeat,
    /// A `PUBLISH TO` message a committed transaction owes its topic. The
    /// event's `new_value` holds the encoded [`crate::wal::RedoPublish`].
    /// The Event Plane sends it to the topic. It writes no row.
    Publish,
}

impl WriteOp {
    /// Whether this operation should trigger CDC routing, triggers, and MVs.
    /// Heartbeats and publishes write no row, so they are not data events.
    pub fn is_data_event(&self) -> bool {
        !matches!(self, Self::Heartbeat | Self::Publish)
    }
}

impl std::fmt::Display for WriteOp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Insert => write!(f, "INSERT"),
            Self::Update => write!(f, "UPDATE"),
            Self::Delete => write!(f, "DELETE"),
            Self::BulkInsert { count } => write!(f, "BULK_INSERT({count})"),
            Self::BulkDelete { count } => write!(f, "BULK_DELETE({count})"),
            Self::Heartbeat => write!(f, "HEARTBEAT"),
            Self::Publish => write!(f, "PUBLISH"),
        }
    }
}

pub use super::source::EventSource;

/// Deserialize a MessagePack or JSON payload into a [`serde_json::Map`].
///
/// WriteEvent payloads are stored in the same format as the WAL payload
/// (MessagePack for schemaless documents, Binary Tuple for strict).
/// Tries MessagePack first, then JSON fallback. Returns `None` if neither
/// succeeds (e.g. Binary Tuple payloads that need schema-aware decoding).
pub fn deserialize_event_payload(
    bytes: &[u8],
) -> Option<serde_json::Map<String, serde_json::Value>> {
    // A native body reads as the plain body of the same values.
    if let Ok(serde_json::Value::Object(map)) =
        crate::data::executor::response_codec::decode_body_plain_json(bytes)
    {
        return Some(map);
    }
    if let Ok(serde_json::Value::Object(map)) = sonic_rs::from_slice::<serde_json::Value>(bytes) {
        return Some(map);
    }
    None
}

#[cfg(test)]
#[path = "types_tests.rs"]
mod tests;
