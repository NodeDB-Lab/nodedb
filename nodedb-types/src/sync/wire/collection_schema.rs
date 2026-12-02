// SPDX-License-Identifier: Apache-2.0

//! Standardized collection descriptor + wire envelope for sync.

use serde::{Deserialize, Serialize};

use crate::collection::CollectionType;
use crate::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
use crate::columnar::ColumnDef;
use crate::hlc::Hlc;
use crate::id::DatabaseId;

/// Standardized, engine-agnostic descriptor of a collection's identity + engine
/// config. This is the single unit that travels over sync so any peer can
/// materialize the collection in its catalog with the correct engine. Reused by
/// emit/receive/conversion paths in later units.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct CollectionDescriptor {
    /// Numeric tenant ID the collection belongs to.
    pub tenant_id: u64,
    /// Database the collection lives in.
    pub database_id: DatabaseId,
    /// Collection name.
    pub name: String,
    /// Storage engine + engine-specific configuration.
    pub collection_type: CollectionType,
    /// Whether the collection tracks system-time + valid-time versions.
    pub bitemporal: bool,
    /// Whether this collection uses CRDT (Loro) storage for offline-first sync.
    pub crdt: bool,
    /// Lightweight field type hints, e.g. `[("email", "string")]`.
    pub fields: Vec<(String, String)>,
    /// Which engine serves as the primary access path for this collection.
    pub primary: PrimaryEngine,
    /// Vector-primary configuration, present when `primary == PrimaryEngine::Vector`.
    pub vector_primary: Option<VectorPrimaryConfig>,
    /// How rows are distributed across vShards.
    pub partition_strategy: PartitionStrategy,
    /// Every declared primary-key column, in schema order. Empty when none
    /// is declared. Two or more columns form a composite key, which names a
    /// row by all of them.
    pub declared_primary_key: Vec<String>,
    /// Monotonic version of this descriptor, bumped on schema-affecting change.
    pub descriptor_version: u64,
    /// Every column `ALTER ... ADD COLUMN` added to a columnar, timeseries or
    /// spatial collection, with its `added_at_version` and its backfill. A
    /// row stored before a column existed reads that column's backfill.
    /// Empty for every other collection.
    #[serde(default)]
    pub added_columns: Vec<ColumnDef>,
}

/// Wire envelope announcing a collection's descriptor to a sync peer (opcode 0x13).
///
/// Origin answers a client announce with its own `CollectionSchema` frame.
/// That reply carries the descriptor Origin holds and the collection's
/// incarnation. The client adopts both, since its own announce never
/// overwrites an existing collection. A refused announce answers a
/// `CollectionSchemaReject` frame (0x17).
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct CollectionSchemaSyncMsg {
    /// The collection's engine-agnostic descriptor.
    pub descriptor: CollectionDescriptor,
    /// The collection's incarnation: the HLC of the put that created it.
    /// In an Origin frame it is the value every `DeltaPushMsg` for the
    /// collection must state as `collection_incarnation`.
    pub creation_hlc: Hlc,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::wire::{SyncFrame, SyncMessageType};

    #[test]
    fn collection_descriptor_msgpack_roundtrip() {
        let descriptor = CollectionDescriptor {
            tenant_id: 7,
            database_id: DatabaseId::new(1024),
            name: "users".into(),
            collection_type: CollectionType::document(),
            bitemporal: true,
            crdt: true,
            fields: vec![("email".into(), "string".into())],
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: PartitionStrategy::CollectionHomed,
            declared_primary_key: vec!["id".into()],
            descriptor_version: 3,
            added_columns: Vec::new(),
        };
        let msg = CollectionSchemaSyncMsg {
            descriptor,
            creation_hlc: Hlc {
                wall_ns: 123,
                logical: 1,
            },
        };
        let frame = SyncFrame::new_msgpack(SyncMessageType::CollectionSchema, &msg).unwrap();
        let bytes = frame.to_bytes();
        let decoded = SyncFrame::from_bytes(&bytes).unwrap();
        assert_eq!(decoded.msg_type, SyncMessageType::CollectionSchema);
        let decoded_msg: CollectionSchemaSyncMsg = decoded.decode_body().unwrap();
        assert_eq!(decoded_msg.descriptor.name, "users");
        assert_eq!(decoded_msg.descriptor.tenant_id, 7);
        assert!(decoded_msg.descriptor.bitemporal);
        assert!(decoded_msg.descriptor.crdt);
        assert_eq!(decoded_msg.descriptor.primary, PrimaryEngine::Document);
        assert_eq!(decoded_msg.descriptor.declared_primary_key, vec!["id"]);
    }

    /// The announce a Lite client sends for a fresh CRDT document collection
    /// decodes through the frame path Origin's session dispatch reads.
    #[test]
    fn lite_document_announce_decodes_through_the_frame() {
        let msg = CollectionSchemaSyncMsg {
            descriptor: CollectionDescriptor {
                tenant_id: 1,
                database_id: DatabaseId::DEFAULT,
                name: "interop_test".into(),
                collection_type: CollectionType::document(),
                bitemporal: false,
                crdt: true,
                fields: Vec::new(),
                primary: PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: PartitionStrategy::default(),
                declared_primary_key: Vec::new(),
                descriptor_version: 1,
                added_columns: Vec::new(),
            },
            creation_hlc: Hlc::ZERO,
        };
        let bytes = SyncFrame::try_encode(SyncMessageType::CollectionSchema, &msg)
            .expect("encode")
            .to_bytes();
        let frame = SyncFrame::from_bytes(&bytes).expect("frame");
        let decoded = zerompk::from_msgpack::<CollectionSchemaSyncMsg>(&frame.body)
            .unwrap_or_else(|e| panic!("announce body does not decode: {e}"));
        assert_eq!(decoded, msg);
    }

    /// A composite key crosses the wire as every key column, in order.
    #[test]
    fn composite_declared_key_roundtrips_in_order() {
        let descriptor = CollectionDescriptor {
            tenant_id: 7,
            database_id: DatabaseId::new(1024),
            name: "metrics".into(),
            collection_type: CollectionType::columnar(),
            bitemporal: false,
            crdt: false,
            fields: vec![
                ("region".into(), "TEXT PRIMARY KEY".into()),
                ("id".into(), "INT PRIMARY KEY".into()),
            ],
            primary: PrimaryEngine::Columnar,
            vector_primary: None,
            partition_strategy: PartitionStrategy::CollectionHomed,
            declared_primary_key: vec!["region".into(), "id".into()],
            descriptor_version: 1,
            added_columns: Vec::new(),
        };
        let bytes = zerompk::to_msgpack_vec(&descriptor).expect("encode");
        let back: CollectionDescriptor = zerompk::from_msgpack(&bytes).expect("decode");
        assert_eq!(back.declared_primary_key, vec!["region", "id"]);
    }

    #[test]
    fn collection_schema_opcode() {
        assert_eq!(
            SyncMessageType::from_u8(0x13),
            Some(SyncMessageType::CollectionSchema)
        );
        assert_eq!(SyncMessageType::CollectionSchema as u8, 0x13);
    }
}
