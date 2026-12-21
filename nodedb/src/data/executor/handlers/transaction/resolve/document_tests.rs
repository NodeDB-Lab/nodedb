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
    serialize(&overlay, "docs", Some(&schema), &[(7, 900)], &mut ops).expect("serialize strict");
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
    let err =
        serialize(&tombstone, "notes", None, &[], &mut ops).expect_err("an unstamped tombstone");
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
