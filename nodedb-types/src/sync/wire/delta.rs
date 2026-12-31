// SPDX-License-Identifier: Apache-2.0

//! Delta push / ack / reject / collection-purged messages.

use serde::{Deserialize, Serialize};

use crate::DatabaseId;
use crate::hlc::Hlc;
use crate::sync::compensation::CompensationHint;
use crate::sync::wire::ack_status::AckStatus;

/// Delta push message (client → server, 0x10).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct DeltaPushMsg {
    /// Collection the delta applies to.
    pub collection: String,
    /// Document ID.
    pub document_id: String,
    /// Loro CRDT delta bytes.
    pub delta: Vec<u8>,
    /// Client's peer ID (for CRDT identity).
    pub peer_id: u64,
    /// Per-mutation unique ID for dedup.
    pub mutation_id: u64,
    /// CRC32C checksum of `delta` bytes for integrity verification.
    /// Computed by sender, validated by receiver.
    pub checksum: u32,
    /// First valid instant of every row version the delta writes, in ms
    /// since the Unix epoch.
    ///
    /// A CRDT row body never carries valid time, so the interval rides
    /// here. `None` together with `valid_until_ms: None` names no interval.
    /// Origin then keeps the row's stored interval. A new row gets
    /// `[i64::MIN, i64::MAX)`.
    pub valid_from_ms: Option<i64>,
    /// End of validity of every row version the delta writes, exclusive.
    /// `None` with a `valid_from_ms` is open-ended. Origin refuses an end
    /// without a start, and an empty interval.
    pub valid_until_ms: Option<i64>,
    /// The delta changes the row's valid interval only. `delta` is empty
    /// and the envelope names at least one bound. Origin writes a new
    /// version of the existing row with its current body and the interval.
    /// Origin refuses one for a missing row or a collection without valid
    /// time. The signature binds this flag.
    pub interval_only: bool,
    /// Device wall clock when the delta was pushed, in ms since the Unix
    /// epoch. Origin compares it to its own clock for the skew warning.
    pub device_sent_ms: i64,
    /// Stable identity of the originating producer (Lite peer ID or Origin node ID).
    pub producer_id: u64,
    /// Monotonic epoch counter incremented on every producer restart.
    pub epoch: u64,
    /// Per-stream monotonic sequence number within the epoch.
    pub seq: u64,
    /// Authenticated device identifier used in delta-key derivation.
    pub device_id: u64,
    /// HMAC-SHA256 over the session epoch, collection, document id, both
    /// valid-time bounds, the interval-only flag, exact delta bytes, and the authenticated
    /// user/device/sequence tuple.
    /// All zeros denotes an unsigned delta.
    pub delta_signature: [u8; 32],
    /// The incarnation of the collection the client built this delta
    /// against: the `creation_hlc` Origin announced with the collection's
    /// descriptor. Origin refuses a delta for an incarnation the collection
    /// no longer holds, because a drop and a same-name create replaced it.
    /// Every client the handshake admits states one: Origin refuses
    /// `Hlc::ZERO` the same way.
    pub collection_incarnation: crate::hlc::Hlc,
}

/// Delta acknowledgment (server → client, 0x11).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct DeltaAckMsg {
    /// Mutation ID being acknowledged.
    pub mutation_id: u64,
    /// Server-assigned LSN for this mutation.
    pub lsn: u64,
    /// Absolute clock-skew between `device_sent_ms` and the Origin wall
    /// clock at commit, in milliseconds. `None` when the skew is within
    /// tolerance (≤ 24h). Clients surface it as a warning.
    #[serde(default)]
    pub clock_skew_warning_ms: Option<i64>,
    /// Highest sequence number from this producer that has been durably applied.
    /// 0 when the server has not yet recorded a sequence for this producer.
    #[serde(default)]
    pub applied_seq: u64,
    /// Idempotency outcome of the acknowledged message.
    #[serde(default)]
    pub status: AckStatus,
}

/// Delta rejection (server → client, 0x12).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct DeltaRejectMsg {
    /// Mutation ID being rejected.
    pub mutation_id: u64,
    /// Reason for rejection.
    pub reason: String,
    /// Compensation hints for the client.
    pub compensation: Option<CompensationHint>,
}

/// Collection purged notification (server → client, 0x14).
///
/// Origin sends one when it hard-deletes a collection: `DROP COLLECTION ...
/// PURGE`, or the retention sweep after a soft `DROP COLLECTION`. An online
/// session gets it once the purge reclaimed storage. A reconnecting session
/// gets it before its `HandshakeAck` for every purge past the client's
/// `last_server_watermark`.
///
/// The receiving Lite client:
///
/// 1. Drops the collection's local state in every engine, durably.
/// 2. Drops the collection's pending outbound writes.
/// 3. Ends every shape subscription on the collection.
/// 4. Fires the `on_collection_purged` client-trait callback.
///
/// A client that holds a later incarnation of the name than `incarnation`
/// keeps it: the purge removed an earlier collection of the same name.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct CollectionPurgedMsg {
    /// Numeric tenant ID the collection belonged to.
    pub tenant_id: u64,
    /// Database containing the purged collection.
    pub database_id: DatabaseId,
    /// Collection name.
    pub name: String,
    /// Metadata Raft log index of the entry that committed the purge. It is
    /// in the same position space as `HandshakeAckMsg::server_watermark`.
    pub purge_index: u64,
    /// Incarnation of the purged collection: the HLC of the put that created
    /// it.
    pub incarnation: Hlc,
}

/// Row-level operation carried by a [`RowPushMsg`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Default,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum RowOp {
    /// The row was created or updated; `payload` is its post-image.
    #[default]
    Upsert,
    /// The row was removed; `payload` is empty.
    Delete,
}

/// Row post-image push (server → client, 0x15).
///
/// Origin sends this for writes that originated on the server — SQL DML, or
/// DDL-managed system rows such as retention policies and alerts — where there
/// is no client-authored CRDT operation to replicate. The peer applies it as a
/// row upsert or delete against its local state.
///
/// Deliberately NOT [`DeltaPushMsg`]: that message is client → server and its
/// `delta` field is Loro update bytes. Carrying a MessagePack post-image in it
/// would leave the receiver unable to tell the two encodings apart, and the
/// operation (upsert vs delete) would have to be inferred from an empty
/// payload rather than stated.
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct RowPushMsg {
    /// Collection the row belongs to.
    pub collection: String,
    /// Row / document ID.
    pub document_id: String,
    /// MessagePack-encoded row post-image. Empty for [`RowOp::Delete`].
    pub payload: Vec<u8>,
    /// Whether the row was written or removed.
    pub op: RowOp,
    /// First valid instant of the row version the upsert reflects, in ms
    /// since the Unix epoch. Origin sends the stored bound.
    ///
    /// `[i64::MIN, i64::MAX)` is all time. A delete carries all time, and
    /// the receiver reads no interval from it.
    pub valid_from_ms: i64,
    /// End of validity of the row version the upsert reflects, exclusive.
    pub valid_until_ms: i64,
    /// Origin-assigned WAL LSN for the write, when known (`0` otherwise).
    #[serde(default)]
    pub lsn: u64,
    /// Originating peer / node ID.
    #[serde(default)]
    pub peer_id: u64,
    /// Per-collection monotonic sequence, for ordering diagnostics.
    #[serde(default)]
    pub sequence: u64,
    /// Optional Loro CRDT update bytes for this row write, when Origin holds
    /// Loro history for the collection. Empty for SQL-only / non-CRDT writes.
    #[serde(default)]
    pub crdt_bytes: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::wire::{SyncFrame, SyncMessageType};

    #[test]
    fn delta_reject_with_compensation() {
        let reject = DeltaRejectMsg {
            mutation_id: 42,
            reason: "unique violation".into(),
            compensation: Some(CompensationHint::UniqueViolation {
                field: "email".into(),
                conflicting_value: "alice@example.com".into(),
            }),
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::DeltaReject, &reject).unwrap();
        let decoded: DeltaRejectMsg = SyncFrame::from_bytes(&frame.to_bytes())
            .unwrap()
            .decode_body()
            .unwrap();
        assert_eq!(decoded.mutation_id, 42);
        assert!(matches!(
            decoded.compensation,
            Some(CompensationHint::UniqueViolation { .. })
        ));
    }

    #[test]
    fn collection_purged_roundtrip() {
        let msg = CollectionPurgedMsg {
            tenant_id: 7,
            database_id: DatabaseId::new(42),
            name: "embeddings".into(),
            purge_index: 987_654_321,
            incarnation: Hlc::new(1_700_000_000_000_000_000, 2),
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::CollectionPurged, &msg).unwrap();
        let bytes = frame.to_bytes();
        assert_eq!(bytes[0], SyncFrame::FORMAT_VERSION);
        assert_eq!(bytes[1], 0x14);
        let decoded: CollectionPurgedMsg = SyncFrame::from_bytes(&bytes)
            .unwrap()
            .decode_body()
            .unwrap();
        assert_eq!(decoded.tenant_id, 7);
        assert_eq!(decoded.database_id, DatabaseId::new(42));
        assert_eq!(decoded.name, "embeddings");
        assert_eq!(decoded.purge_index, 987_654_321);
        assert_eq!(decoded.incarnation, Hlc::new(1_700_000_000_000_000_000, 2));
    }

    #[test]
    fn row_push_carries_the_valid_interval() {
        let msg = RowPushMsg {
            collection: "docs".into(),
            document_id: "d1".into(),
            payload: vec![0x80],
            op: RowOp::Upsert,
            valid_from_ms: 100,
            valid_until_ms: 200,
            lsn: 7,
            peer_id: 1,
            sequence: 3,
            crdt_bytes: Vec::new(),
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::RowPush, &msg).unwrap();
        let decoded: RowPushMsg = SyncFrame::from_bytes(&frame.to_bytes())
            .unwrap()
            .decode_body()
            .unwrap();
        assert_eq!((decoded.valid_from_ms, decoded.valid_until_ms), (100, 200));
        assert!(decoded.crdt_bytes.is_empty());
    }

    #[test]
    fn row_push_roundtrips_crdt_bytes() {
        let ops = vec![0x6c, 0x6f, 0x72, 0x6f, 1, 2, 3];
        let msg = RowPushMsg {
            collection: "docs".into(),
            document_id: "d1".into(),
            payload: vec![0x80],
            op: RowOp::Upsert,
            valid_from_ms: 100,
            valid_until_ms: 200,
            lsn: 7,
            peer_id: 1,
            sequence: 3,
            crdt_bytes: ops.clone(),
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::RowPush, &msg).unwrap();
        let decoded: RowPushMsg = SyncFrame::from_bytes(&frame.to_bytes())
            .unwrap()
            .decode_body()
            .unwrap();
        assert_eq!(decoded.crdt_bytes, ops);
    }
}
