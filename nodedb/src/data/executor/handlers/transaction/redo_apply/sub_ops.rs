// SPDX-License-Identifier: BUSL-1.1

//! Typed views of the redo sub-records the committed-redo apply inspects
//! before and after the replay arms run.
//!
//! The decoders accept exactly the payload shapes the transaction resolver
//! emits and the replay arms decode. A document `Put` / `Delete` decodes
//! through `crate::wal::DocumentPutRedo` / `crate::wal::DocumentDeleteRedo`.
//! A KV write carries its leading `"kv_*"` discriminator. KV and
//! graph `Put` / `Delete` payloads never decode as a document tuple, and
//! document payloads never decode as KV.

use nodedb_wal::record::RecordType;

use crate::data::executor::handlers::spill::tiered::SpillWeight;
use crate::wal::{DocumentDeleteRedo, DocumentPutRedo, RedoSubRecord};

/// A document write inside a redo record.
pub(in crate::data::executor) enum RedoDocOp {
    Put {
        collection: String,
        document_id: String,
        /// The post-image as MessagePack.
        value: Vec<u8>,
        surrogate: u32,
        /// A clone copy: it installs only where its row holds no version.
        clone_copy: bool,
    },
    Delete {
        collection: String,
        surrogate: u32,
    },
}

impl RedoDocOp {
    pub(in crate::data::executor) fn collection(&self) -> &str {
        match self {
            Self::Put { collection, .. } | Self::Delete { collection, .. } => collection,
        }
    }

    pub(in crate::data::executor) fn surrogate(&self) -> u32 {
        match self {
            Self::Put { surrogate, .. } | Self::Delete { surrogate, .. } => *surrogate,
        }
    }
}

/// The document writes in `ops`, in record order.
pub(in crate::data::executor) fn document_ops(ops: &[RedoSubRecord]) -> Vec<RedoDocOp> {
    ops.iter().filter_map(document_op).collect()
}

/// The document write `sub` holds, `None` for any other sub-record.
pub(super) fn document_op(sub: &RedoSubRecord) -> Option<RedoDocOp> {
    match RecordType::from_raw(sub.record_type) {
        Some(RecordType::Put) => DocumentPutRedo::decode(&sub.payload).map(|put| RedoDocOp::Put {
            collection: put.collection,
            document_id: put.document_id,
            value: put.value,
            surrogate: put.surrogate,
            clone_copy: put.clone_copy,
        }),
        Some(RecordType::Delete) => {
            DocumentDeleteRedo::decode(&sub.payload).map(|delete| RedoDocOp::Delete {
                collection: delete.collection,
                surrogate: delete.surrogate,
            })
        }
        _ => None,
    }
}

/// A KV write inside a redo record.
pub(in crate::data::executor) enum RedoKvOp {
    Put {
        collection: String,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        collection: String,
        keys: Vec<Vec<u8>>,
    },
}

impl RedoKvOp {
    /// The database-qualified collection the write goes to.
    pub(in crate::data::executor) fn collection(&self) -> &str {
        match self {
            Self::Put { collection, .. } | Self::Delete { collection, .. } => collection,
        }
    }
}

type KvPut = crate::data::executor::wal_replay::kv_put::KvPutTuple;
type KvDelete = (String, String, Vec<Vec<u8>>);

/// The KV point writes in `ops`, in record order. A `kv_truncate` carries no
/// per-key identity and is not listed.
pub(in crate::data::executor) fn kv_ops(ops: &[RedoSubRecord]) -> Vec<RedoKvOp> {
    ops.iter().filter_map(kv_op).collect()
}

/// The KV point write `sub` holds, `None` for any other sub-record and for a
/// `kv_truncate`.
pub(super) fn kv_op(sub: &RedoSubRecord) -> Option<RedoKvOp> {
    match RecordType::from_raw(sub.record_type) {
        Some(RecordType::Put) => zerompk::from_msgpack::<KvPut>(&sub.payload)
            .ok()
            .filter(|(disc, ..)| disc == "kv_put")
            .map(|(_, collection, key, value, ..)| RedoKvOp::Put {
                collection,
                key,
                value,
            })
            .or_else(|| restored_live_put(&sub.payload)),
        Some(RecordType::Delete) => zerompk::from_msgpack::<KvDelete>(&sub.payload)
            .ok()
            .filter(|(disc, ..)| disc == "kv_delete")
            .map(|(_, collection, keys)| RedoKvOp::Delete { collection, keys }),
        _ => None,
    }
}

type KvExpire = (String, String, Vec<u8>, u64, u64);
type KvPersist = (String, String, Vec<u8>);

/// The collection and key whose expiry `sub` changes with no new value,
/// `None` for any other sub-record. [`kv_op`] leaves it out: it publishes no
/// row value.
pub(super) fn kv_ttl_change(sub: &RedoSubRecord) -> Option<(String, Vec<u8>)> {
    if RecordType::from_raw(sub.record_type) != Some(RecordType::Put) {
        return None;
    }
    zerompk::from_msgpack::<KvExpire>(&sub.payload)
        .ok()
        .filter(|(disc, ..)| disc == "kv_expire")
        .map(|(_, collection, key, ..)| (collection, key))
        .or_else(|| {
            zerompk::from_msgpack::<KvPersist>(&sub.payload)
                .ok()
                .filter(|(disc, ..)| disc == "kv_persist")
                .map(|(_, collection, key)| (collection, key))
        })
}

/// The live row of a restored KV key, as the put its install publishes. A
/// key the backup holds deleted publishes nothing, and neither does a clone
/// copy.
fn restored_live_put(payload: &[u8]) -> Option<RedoKvOp> {
    let restored = crate::wal::KvRestoreRedo::decode(payload)?;
    // A clone copy changes nothing a reader of the clone sees.
    if restored.clone_copy {
        return None;
    }
    let live = restored.live?;
    Some(RedoKvOp::Put {
        collection: restored.collection,
        key: restored.key,
        value: live.value,
    })
}

/// A graph node-label delta inside a redo record.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(super) struct RedoLabelOp {
    pub node_id: String,
    pub labels: Vec<String>,
    /// `true` for a label set, `false` for a removal.
    pub is_set: bool,
}

impl SpillWeight for RedoLabelOp {
    fn spill_weight(&self) -> usize {
        self.node_id.spill_weight() + self.labels.spill_weight() + 1
    }
}

/// The node-label deltas in `ops`, in record order.
pub(super) fn label_ops(ops: &[RedoSubRecord]) -> Vec<RedoLabelOp> {
    ops.iter().filter_map(label_op).collect()
}

/// The node-label delta `sub` holds, `None` for any other sub-record.
pub(super) fn label_op(sub: &RedoSubRecord) -> Option<RedoLabelOp> {
    let is_set = match RecordType::from_raw(sub.record_type) {
        Some(RecordType::GraphNodeLabelSet) => true,
        Some(RecordType::GraphNodeLabelRemove) => false,
        _ => return None,
    };
    let op = crate::wal::NodeLabelRedo::decode(&sub.payload).ok()?;
    Some(RedoLabelOp {
        node_id: op.node_id,
        labels: op.labels,
        is_set,
    })
}

#[cfg(test)]
#[path = "sub_ops_tests.rs"]
mod tests;
