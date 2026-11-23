// SPDX-License-Identifier: BUSL-1.1

//! Document serializer for transaction resolve.
//!
//! Turns the document post-images a transaction staged into its overlay into
//! the engine-native WAL sub-record shapes the document redo replay path
//! decodes (`wal_replay_redo_document.rs`) — the SAME shapes the autocommit
//! document WAL path produces, so producer and replay share one encoding:
//!
//! * A staged value ([`Staged::Put`]) → `RecordType::Put`, the 8-tuple
//!   `(collection, document_id, value, Option<SyncProvenance>, surrogate,
//!   sys_from, valid_from_ms, valid_until_ms)`. `sys_from` is the
//!   resolve-time stamp (`doc_ordinal`), so replay restores the row on the
//!   versioned store at the version key the commit-time install uses.
//! * A staged tombstone ([`Staged::Tombstone`]) → `RecordType::Delete`, the
//!   5-tuple `(collection, document_id, Option<SyncProvenance>, surrogate,
//!   sys_from)`. The redo delete shape carries the surrogate (unlike the
//!   autocommit delete shape) because replay keys redb by
//!   `StorageKey::for_surrogate(surrogate)`. `sys_from` is the resolve-time
//!   tombstone ordinal, so every apply of the record writes the same version
//!   key.
//!
//! Every staged row is stamped as it serializes. A stamp that does not
//! resolve fails the resolve: the record never carries an unstamped
//! document write.
//!
//! ## Stored form vs replay input
//!
//! The overlay body is in STORED form, which differs by storage mode:
//!
//! * **Schemaless** collections store canonical MessagePack — emitted verbatim.
//! * **Strict** collections store a Binary Tuple, NOT MessagePack. The redo
//!   `value` is consumed on replay by `apply_point_put`, which re-encodes it
//!   via `bytes_to_binary_tuple` and therefore expects MessagePack. Emitting
//!   the Binary Tuple verbatim would fail that decode and silently drop every
//!   strict-mode row. So a strict body is decoded back to canonical MessagePack
//!   with [`strict_format::binary_tuple_to_msgpack`] — the exact `Value →
//!   MessagePack` inverse of the `MessagePack → Value → Binary Tuple` pipeline
//!   `bytes_to_binary_tuple` runs on replay, so the round-trip is lossless (no
//!   JSON intermediary that could drop type fidelity).
//!
//! ## `SyncProvenance`
//!
//! Ordinary transaction writes carry no CRDT sync provenance, so the fourth
//! tuple element is `None` — matching the autocommit redo producer and the
//! replay decoder, both of which treat it as `Option<SyncProvenance>`.
//!
//! ## Staged TRUNCATE
//!
//! A truncated collection additionally emits one `RecordType::Delete` per base
//! row the truncate removes ([`super::document_truncate::serialize_truncated_base_rows`]): the redo
//! record is all a replica installs, so every removed row travels in it. Base
//! rows superseded by an overlay entry are covered by that entry instead.
//!
//! ## Determinism
//!
//! Entries emit in the overlay's merged identity order: the key-byte order
//! of each row's encoded client identity. The order is a function of the
//! staged rows alone, so two replicas resolving the same transaction produce
//! byte-identical redo ops, and the resolve holds no row it has emitted.

use nodedb_types::RowIdentity;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_wal::record::RecordType;

use crate::data::executor::handlers::transaction::overlay::{Staged, StagedValidity, TxnOverlay};
use crate::data::executor::strict_format;
use crate::types::{DatabaseId, TenantId};
use crate::wal::RedoSubRecord;

use super::sink::OpSink;

/// The staged rows of one document collection.
#[derive(Clone, Copy)]
pub(super) struct StagedDocuments<'a> {
    pub overlay: &'a TxnOverlay,
    pub coll_key: &'a (DatabaseId, TenantId, String),
    /// `Some` for a strict (Binary Tuple) collection, `None` for a
    /// schemaless (already MessagePack) one.
    pub strict_schema: Option<&'a StrictSchema>,
}

/// Append the redo sub-records for every document post-image staged in
/// `docs` to `ops`, in the overlay's identity order. Each row's version
/// takes the stamp `sys_from_of(surrogate)` gives. A put takes the valid
/// interval `valid_of(surrogate)` gives.
///
/// A strict `Put` body is decoded back to MessagePack before emission so
/// replay's `bytes_to_binary_tuple` can re-encode it (see module docs).
pub(super) fn serialize_document_collection(
    docs: StagedDocuments<'_>,
    sys_from_of: &mut dyn FnMut(u32) -> crate::Result<i64>,
    valid_of: &mut dyn FnMut(u32) -> crate::Result<(i64, i64)>,
    ops: &mut dyn OpSink,
) -> crate::Result<()> {
    let collection = docs.coll_key.2.as_str();
    for row in staged_document_rows(docs.overlay, docs.coll_key, docs.strict_schema) {
        let row = row?;
        let sys_from = sys_from_of(row.surrogate)?;
        match row.value {
            Some(value) => {
                let prov: Option<SyncProvenance> = None;
                // The interval the put staged wins. A put that staged none
                // takes the interval `valid_of` gives.
                let (valid_from_ms, valid_until_ms) = match docs
                    .overlay
                    .staged_validity(docs.coll_key, row.surrogate)?
                {
                    StagedValidity::Interval(valid) => (valid.from_ms, valid.until_ms),
                    StagedValidity::Deleted | StagedValidity::Unstaged => valid_of(row.surrogate)?,
                };
                let payload = zerompk::to_msgpack_vec(&(
                    collection,
                    row.doc_id.as_str(),
                    value,
                    prov,
                    row.surrogate,
                    sys_from,
                    valid_from_ms,
                    valid_until_ms,
                ))
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("document resolve put: {e}"),
                })?;
                ops.push(RedoSubRecord {
                    record_type: RecordType::Put as u32,
                    payload,
                });
            }
            None => ops.push(delete_sub_record(
                collection,
                &row.doc_id,
                row.surrogate,
                sys_from,
            )?),
        }
    }
    Ok(())
}

/// One document row a transaction staged for `coll_key`, as its redo entry
/// writes it.
pub(super) struct StagedDocumentRow {
    pub doc_id: RowIdentity,
    pub surrogate: u32,
    /// The redo `value` of a put. `None` for a delete.
    pub value: Option<Vec<u8>>,
}

/// Every document row staged in `overlay` for `coll_key`, in the overlay's
/// identity order, with the value its redo put carries. The resolve
/// serializes these rows, and the Calvin stage judges them at its commit
/// boundary. The walk holds one row at a time.
pub(super) fn staged_document_rows<'a>(
    overlay: &'a TxnOverlay,
    coll_key: &(DatabaseId, TenantId, String),
    strict_schema: Option<&'a StrictSchema>,
) -> impl Iterator<Item = crate::Result<StagedDocumentRow>> + 'a {
    overlay
        .iter_staged_bindings_for_collection(coll_key)
        .map(move |item| {
            let (doc_id, surrogate, staged) = item?;
            let value = match &*staged {
                Staged::Put(body) => Some(redo_put_value(body, strict_schema, &doc_id)?),
                Staged::Tombstone => None,
            };
            Ok(StagedDocumentRow {
                doc_id,
                surrogate,
                value,
            })
        })
}

/// The redo `value` of the staged put `body` of row `doc_id`: the body a
/// replay hands to `apply_point_put`. A strict Binary Tuple decodes back to
/// MessagePack (see module docs). A schemaless body is its own value.
pub(in crate::data::executor) fn redo_put_value(
    body: &[u8],
    strict_schema: Option<&StrictSchema>,
    doc_id: &RowIdentity,
) -> crate::Result<Vec<u8>> {
    match strict_schema {
        Some(schema) => strict_format::binary_tuple_to_msgpack(body, schema).ok_or_else(|| {
            crate::Error::Storage {
                engine: "binary_tuple".into(),
                detail: format!(
                    "document resolve: failed to decode Binary Tuple for staged put of \
                         '{doc_id}'"
                ),
            }
        }),
        None => Ok(body.to_vec()),
    }
}

/// The `RecordType::Delete` redo sub-record for one row:
/// `(collection, document_id, Option<SyncProvenance>, surrogate, sys_from)`,
/// where `sys_from` is the tombstone's system-time ordinal.
pub(super) fn delete_sub_record(
    collection: &str,
    doc_id: &RowIdentity,
    surrogate: u32,
    sys_from: i64,
) -> crate::Result<RedoSubRecord> {
    let prov: Option<SyncProvenance> = None;
    let payload =
        zerompk::to_msgpack_vec(&(collection, doc_id.as_str(), prov, surrogate, sys_from))
            .map_err(|e| crate::Error::Serialization {
                format: "msgpack".into(),
                detail: format!("document resolve delete: {e}"),
            })?;
    Ok(RedoSubRecord {
        record_type: RecordType::Delete as u32,
        payload,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    const DB: u64 = 0;
    const TID: u64 = 1;

    fn coll_key(coll: &str) -> (DatabaseId, TenantId, String) {
        (DatabaseId::new(DB), TenantId::new(TID), coll.to_string())
    }

    fn strict_schema() -> StrictSchema {
        StrictSchema::new(vec![
            ColumnDef::required("_rowid", ColumnType::Int64),
            ColumnDef::nullable("body", ColumnType::String),
        ])
        .unwrap()
    }

    /// A strict stored body (Binary Tuple) carrying `_rowid` + `body`, exactly
    /// as the strict staging path would leave it in the overlay.
    fn strict_tuple(rowid: i64, body: &str) -> Vec<u8> {
        let mut obj = std::collections::HashMap::new();
        obj.insert("_rowid".to_string(), Value::Integer(rowid));
        obj.insert("body".to_string(), Value::String(body.to_string()));
        strict_format::value_to_binary_tuple(&Value::Object(obj), &strict_schema(), "docs")
            .expect("encode binary tuple")
    }

    /// A schemaless stored body: canonical MessagePack.
    fn schemaless_body(name: &str) -> Vec<u8> {
        let mut obj = std::collections::HashMap::new();
        obj.insert("name".to_string(), Value::String(name.to_string()));
        nodedb_types::value_to_msgpack(&Value::Object(obj)).expect("encode msgpack")
    }

    fn id(text: &str) -> RowIdentity {
        RowIdentity::from_user_key(text)
    }

    /// Serialize `coll` of `overlay`, each row stamped inline from `stamps`
    /// by surrogate. A row `stamps` does not name fails the resolve.
    fn serialize(
        overlay: &TxnOverlay,
        coll: &str,
        strict_schema: Option<&StrictSchema>,
        stamps: &[(u32, i64)],
        ops: &mut Vec<RedoSubRecord>,
    ) -> crate::Result<()> {
        let key = coll_key(coll);
        serialize_document_collection(
            StagedDocuments {
                overlay,
                coll_key: &key,
                strict_schema,
            },
            &mut |surrogate| {
                stamps
                    .iter()
                    .find(|(row, _)| *row == surrogate)
                    .map(|(_, sys_from)| *sys_from)
                    .ok_or_else(|| crate::Error::Internal {
                        detail: format!("row {surrogate} of '{coll}' has no stamp"),
                    })
            },
            &mut |_| Ok((i64::MIN, i64::MAX)),
            ops,
        )
    }

    /// The document put tuple a resolve emits.
    type PutTuple = (
        String,
        String,
        Vec<u8>,
        Option<SyncProvenance>,
        u32,
        i64,
        i64,
        i64,
    );

    #[test]
    fn strict_put_emits_msgpack_not_binary_tuple() {
        let schema = strict_schema();
        let tuple = strict_tuple(7, "elephant");
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_put(coll_key("docs"), 7, &id("row1"), tuple.clone())
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(&overlay, "docs", Some(&schema), &[(7, 900)], &mut ops)
            .expect("serialize strict");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::Put as u32);

        let (collection, doc_id, value, prov, surrogate, sys_from, _, _) =
            zerompk::from_msgpack::<PutTuple>(&ops[0].payload).expect("decode document put tuple");
        assert_eq!(collection, "docs");
        assert_eq!(doc_id, "row1");
        assert_eq!(surrogate, 7);
        assert_eq!(sys_from, 900, "the put carries its pinned stamp");
        assert!(prov.is_none());

        // The critical assertion: the emitted value is NOT the stored Binary
        // Tuple; it is canonical MessagePack that decodes to the document.
        assert_ne!(
            value, tuple,
            "strict body must be decoded to MessagePack, never emitted as the Binary Tuple"
        );
        let decoded = nodedb_types::value_from_msgpack(&value).expect("value is msgpack");
        match decoded {
            Value::Object(map) => {
                assert_eq!(map.get("body"), Some(&Value::String("elephant".into())));
            }
            other => panic!("expected object, got {other:?}"),
        }
    }

    #[test]
    fn schemaless_put_emits_body_verbatim() {
        let body = schemaless_body("alice");
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_put(coll_key("notes"), 3, &id("userpk"), body.clone())
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(&overlay, "notes", None, &[(3, 901)], &mut ops).expect("serialize schemaless");
        assert_eq!(ops.len(), 1);

        let (_c, _d, value, _p, surrogate, _, _, _) =
            zerompk::from_msgpack::<PutTuple>(&ops[0].payload).expect("decode");
        assert_eq!(surrogate, 3);
        assert_eq!(value, body, "schemaless body must be emitted verbatim");
    }

    #[test]
    fn tombstone_emits_delete_carrying_surrogate() {
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_tombstone(coll_key("notes"), 11, &id("gone"))
            .unwrap();

        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(&overlay, "notes", None, &[(11, 902)], &mut ops).expect("serialize delete");
        assert_eq!(ops.len(), 1);
        assert_eq!(ops[0].record_type, RecordType::Delete as u32);

        let (collection, doc_id, prov, surrogate, sys_from) =
            zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32, i64)>(
                &ops[0].payload,
            )
            .expect("decode document delete tuple");
        assert_eq!(collection, "notes");
        assert_eq!(doc_id, "gone");
        assert!(prov.is_none());
        assert_eq!(surrogate, 11, "delete tuple must carry the surrogate");
        assert_eq!(sys_from, 902, "delete tuple must carry its pinned stamp");
    }

    /// A staged row whose stamp does not resolve fails the resolve, for a
    /// put and a tombstone alike.
    #[test]
    fn an_unstamped_row_fails_the_resolve() {
        let mut put = TxnOverlay::new();
        put.insert_put(coll_key("notes"), 5, &id("p"), schemaless_body("p"))
            .unwrap();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        let err = serialize(&put, "notes", None, &[], &mut ops).expect_err("an unstamped put");
        assert!(matches!(err, crate::Error::Internal { .. }), "{err:?}");

        let mut tombstone = TxnOverlay::new();
        tombstone
            .insert_tombstone(coll_key("notes"), 6, &id("t"))
            .unwrap();
        let err = serialize(&tombstone, "notes", None, &[], &mut ops)
            .expect_err("an unstamped tombstone");
        assert!(matches!(err, crate::Error::Internal { .. }), "{err:?}");
        assert!(ops.is_empty(), "no unstamped sub-record is emitted");
    }

    #[test]
    fn a_bitemporal_tombstone_carries_its_resolve_time_system_time() {
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_tombstone(coll_key("hist"), 11, &id("gone"))
            .unwrap();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(&overlay, "hist", None, &[(11, 4_242)], &mut ops).expect("serialize delete");
        let (_c, doc_id, _prov, surrogate, sys) =
            zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32, i64)>(
                &ops[0].payload,
            )
            .expect("decode bitemporal delete tuple");
        assert_eq!(doc_id, "gone");
        assert_eq!(surrogate, 11);
        assert_eq!(sys, 4_242, "the redo delete carries the resolve-time stamp");
    }

    #[test]
    fn entries_emit_in_deterministic_doc_id_order() {
        let mut overlay = TxnOverlay::new();
        overlay
            .insert_put(coll_key("notes"), 30, &id("c"), schemaless_body("c"))
            .unwrap();
        overlay
            .insert_put(coll_key("notes"), 10, &id("a"), schemaless_body("a"))
            .unwrap();
        overlay
            .insert_put(coll_key("notes"), 20, &id("b"), schemaless_body("b"))
            .unwrap();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(
            &overlay,
            "notes",
            None,
            &[(10, 1_000), (20, 1_000), (30, 1_000)],
            &mut ops,
        )
        .expect("serialize");
        let doc_ids: Vec<String> = ops
            .iter()
            .map(|op| {
                zerompk::from_msgpack::<PutTuple>(&op.payload)
                    .expect("decode")
                    .1
            })
            .collect();
        assert_eq!(doc_ids, vec!["a", "b", "c"], "identity key-byte order");
    }

    /// A spilled overlay serializes every row with the stamp the inline
    /// closure gives for its surrogate, a put and a tombstone alike.
    #[test]
    fn a_spilled_overlay_stamps_every_row_inline() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut overlay = TxnOverlay::with_spill(
            crate::data::executor::handlers::spill::tiered::SpillSpace::new(
                dir.path().join("t"),
                "doc",
                0,
            ),
        );
        for n in 1..=20u32 {
            let row = format!("r{n:02}");
            if n % 4 == 0 {
                overlay
                    .insert_tombstone(coll_key("notes"), n, &id(&row))
                    .unwrap();
            } else {
                overlay
                    .insert_put(coll_key("notes"), n, &id(&row), schemaless_body(&row))
                    .unwrap();
            }
        }
        assert!(overlay.spilled_heap_bytes() > 0, "the overlay spilled");
        let stamps: Vec<(u32, i64)> = (1..=20u32).map(|n| (n, 5_000 + i64::from(n))).collect();
        let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
        serialize(&overlay, "notes", None, &stamps, &mut ops).expect("serialize");
        assert_eq!(ops.len(), 20);
        for op in &ops {
            let (surrogate, sys_from) = if op.record_type == RecordType::Put as u32 {
                let (_c, _d, _v, _p, surrogate, sys_from, _, _) =
                    zerompk::from_msgpack::<PutTuple>(&op.payload).expect("put");
                (surrogate, sys_from)
            } else {
                let (_c, _d, _p, surrogate, sys_from) =
                    zerompk::from_msgpack::<(String, String, Option<SyncProvenance>, u32, i64)>(
                        &op.payload,
                    )
                    .expect("delete");
                (surrogate, sys_from)
            };
            assert_eq!(sys_from, 5_000 + i64::from(surrogate), "row {surrogate}");
        }
    }
}
