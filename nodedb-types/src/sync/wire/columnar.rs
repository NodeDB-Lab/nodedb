// SPDX-License-Identifier: Apache-2.0

//! Columnar insert and delete sync messages (client → server / server → client).
//!
//! `ColumnarInsertMsg` carries a batch of typed row values from a Lite
//! client to Origin. Each row is a MessagePack-serialized `Vec<Value>` in
//! schema column order, matching the collection's `ColumnarSchema`.
//!
//! `ColumnarDeleteMsg` carries either a batch of row keys to remove or a
//! whole-collection truncate. Inserts and deletes for one collection share
//! one provenance stream, so their `seq` values form one order.
//!
//! Wire layout mirrors `TimeseriesPushMsg`: typed payload + schema hint +
//! a monotonic `batch_id` for dedup / ACK correlation.

use serde::{Deserialize, Serialize};

use crate::sync::wire::ack_status::AckStatus;

/// Columnar batch insert (client → server, 0xA0).
///
/// Carries one or more rows for a columnar collection. Each entry in
/// `rows` is a MessagePack-serialized `Vec<nodedb_types::value::Value>`
/// with entries in schema column order.
///
/// `schema_bytes` is a MessagePack-serialized `ColumnarSchema`. Origin uses
/// it to create the collection if it does not yet exist (definition-sync
/// guarantees it will already exist in most cases, but the schema hint
/// lets Origin validate column count and types rather than guessing).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct ColumnarInsertMsg {
    /// Lite instance ID (for routing and dedup).
    pub lite_id: String,
    /// Target collection name.
    pub collection: String,
    /// Batch of rows. Each element is MessagePack `Vec<Value>` (schema column order).
    pub rows: Vec<Vec<u8>>,
    /// Monotonic batch ID (Lite-assigned, per-collection). Used for ACK correlation.
    pub batch_id: u64,
    /// MessagePack-serialized `ColumnarSchema`. May be empty for collections
    /// that were already synced via definition-sync.
    #[serde(default)]
    pub schema_bytes: Vec<u8>,
    /// Stable identity of the originating producer.
    pub producer_id: u64,
    /// Monotonic epoch counter incremented on every producer restart.
    pub epoch: u64,
    /// Per-stream monotonic sequence number within the epoch.
    pub seq: u64,
}

/// Columnar insert acknowledgment (server → client, 0xA1).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct ColumnarInsertAckMsg {
    /// Collection acknowledged.
    pub collection: String,
    /// Batch ID from the originating `ColumnarInsertMsg`.
    pub batch_id: u64,
    /// Number of rows successfully inserted.
    pub accepted: u64,
    /// Number of rows rejected (schema mismatch, constraint violation, etc.).
    pub rejected: u64,
    /// Optional rejection detail for the first rejected row.
    #[serde(default)]
    pub reject_reason: Option<String>,
    /// Highest sequence number from this producer that has been durably applied.
    #[serde(default)]
    pub applied_seq: u64,
    /// Idempotency outcome of the acknowledged message.
    #[serde(default)]
    pub status: AckStatus,
}

/// The mutation a `ColumnarDeleteMsg` applies.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum ColumnarDeleteOp {
    /// Remove the rows with these keys.
    ///
    /// Each entry is one MessagePack-serialized `nodedb_types::value::Value`.
    /// A single-column primary key sends that column's value.
    /// A composite primary key sends a `Value::Array` of every key column,
    /// in schema column order.
    /// A key with no matching row is skipped.
    Keys {
        /// Row keys, one MessagePack `Value` per row.
        pks: Vec<Vec<u8>>,
    },
    /// Remove every row of the collection.
    Truncate {
        /// Remove every row version of a bitemporal collection with its rows.
        /// Without it, a bitemporal collection closes each current row and
        /// keeps its versions. The truncate then requires `Admin`.
        erase_history: bool,
    },
}

/// Columnar delete or truncate (client → server, 0xB0).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct ColumnarDeleteMsg {
    /// Lite instance ID (for routing and dedup).
    pub lite_id: String,
    /// Target collection name.
    pub collection: String,
    /// The keys to remove, or a truncate.
    pub op: ColumnarDeleteOp,
    /// Monotonic batch ID (Lite-assigned, per-collection). Used for ACK correlation.
    pub batch_id: u64,
    /// Stable identity of the originating producer.
    pub producer_id: u64,
    /// Monotonic epoch counter incremented on every producer restart.
    pub epoch: u64,
    /// Per-stream monotonic sequence number within the epoch.
    /// The stream is the collection's columnar stream, shared with inserts.
    pub seq: u64,
}

/// Columnar delete acknowledgment (server → client, 0xB1).
#[derive(
    Debug, Clone, Serialize, Deserialize, zerompk::ToMessagePack, zerompk::FromMessagePack,
)]
pub struct ColumnarDeleteAckMsg {
    /// Collection acknowledged.
    pub collection: String,
    /// Batch ID from the originating `ColumnarDeleteMsg`.
    pub batch_id: u64,
    /// Number of keys accepted. A truncate counts as one.
    pub accepted: u64,
    /// Number of keys rejected. A truncate counts as one.
    pub rejected: u64,
    /// Optional rejection detail.
    #[serde(default)]
    pub reject_reason: Option<String>,
    /// Highest sequence number from this producer that has been durably applied.
    #[serde(default)]
    pub applied_seq: u64,
    /// Idempotency outcome of the acknowledged message.
    #[serde(default)]
    pub status: AckStatus,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delete_msg_keys_roundtrip() {
        let msg = ColumnarDeleteMsg {
            lite_id: "lite-1".into(),
            collection: "metrics".into(),
            op: ColumnarDeleteOp::Keys {
                pks: vec![vec![0x01], vec![0x92, 0x01, 0x02]],
            },
            batch_id: 7,
            producer_id: 3,
            epoch: 2,
            seq: 11,
        };
        let bytes = zerompk::to_msgpack_vec(&msg).expect("encode");
        let back: ColumnarDeleteMsg = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(back.op, msg.op);
        assert_eq!(back.seq, 11);
        assert_eq!(back.collection, "metrics");
    }

    #[test]
    fn delete_msg_truncate_roundtrip() {
        let msg = ColumnarDeleteMsg {
            lite_id: "lite-1".into(),
            collection: "metrics".into(),
            op: ColumnarDeleteOp::Truncate {
                erase_history: true,
            },
            batch_id: 1,
            producer_id: 3,
            epoch: 2,
            seq: 12,
        };
        let bytes = zerompk::to_msgpack_vec(&msg).expect("encode");
        let back: ColumnarDeleteMsg = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(
            back.op,
            ColumnarDeleteOp::Truncate {
                erase_history: true
            }
        );
    }
}
