use super::*;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarImageWalRecord};
use nodedb_types::value::Value;
use nodedb_types::{RowIdentity, Surrogate};

use super::super::sink::{RedoSink, drain_spill_ops};
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::wal_replay_columnar_truncate::TruncateFloors;

fn coll_key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(1), "m".to_string())
}

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("valid schema")
}

fn body(id: &str, v: i64) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Array(vec![
        Value::String(id.into()),
        Value::Integer(v),
    ]))
    .expect("encode staged row")
}

fn decode(op: &RedoSubRecord) -> ColumnarImageWalRecord {
    zerompk::from_msgpack(&op.payload).expect("decode image record")
}

fn serialize(overlay: &TxnOverlay) -> Vec<RedoSubRecord> {
    let schema = schema();
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_columnar_collection(
        ColumnarCollectionImages {
            overlay,
            coll_key: &coll_key(),
            schema: Some(&schema),
            schema_bytes: &[],
            stamps: None,
            txn_ordinal: None,
        },
        &mut ops,
        None,
    )
    .expect("serialize");
    ops
}

fn spill_serialize(overlay: &TxnOverlay, max_part_bytes: usize) -> Vec<RedoSubRecord> {
    spill_serialize_with(overlay, &schema(), None, max_part_bytes)
}

fn spill_serialize_with(
    overlay: &TxnOverlay,
    schema: &ColumnarSchema,
    stamps: Option<&BTreeMap<u32, i64>>,
    max_part_bytes: usize,
) -> Vec<RedoSubRecord> {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resolve");
    let mut sink = RedoSink::spill(&path, max_part_bytes, None);
    let budget = sink.sub_record_budget();
    assert!(budget.is_some());
    serialize_columnar_collection(
        ColumnarCollectionImages {
            overlay,
            coll_key: &coll_key(),
            schema: Some(schema),
            schema_bytes: &[],
            stamps,
            txn_ordinal: None,
        },
        &mut sink,
        budget,
    )
    .expect("serialize bounded");
    drain_spill_ops(sink, max_part_bytes)
}

#[test]
fn a_staged_put_carries_the_image_the_transaction_was_shown() {
    let mut overlay = TxnOverlay::new();
    overlay
        .insert_put(
            coll_key(),
            5,
            &RowIdentity::from_user_key("a"),
            body("a", 7),
        )
        .unwrap();
    let ops = serialize(&overlay);
    assert_eq!(ops.len(), 1);
    let record = decode(&ops[0]);
    assert_eq!(record.kind, nodedb_types::columnar::COLUMNAR_IMAGE_KIND);
    assert_eq!(record.rows.len(), 1);
    assert!(record.rows[0].prior_pk_msgpack.is_empty());
    let image =
        nodedb_types::value_from_msgpack(&record.rows[0].image_msgpack).expect("image decodes");
    let Value::Object(map) = image else {
        panic!("image must be an object");
    };
    assert_eq!(map.get("v"), Some(&Value::Integer(7)));
    assert_eq!(map.get("id"), Some(&Value::String("a".into())));
}

#[test]
fn a_tombstone_of_a_base_row_names_its_key_and_an_own_insert_emits_nothing() {
    let mut overlay = TxnOverlay::new();
    let key = nodedb_types::value_to_msgpack(&Value::String("b".into())).expect("key");
    overlay.note_base_pk(&coll_key(), 6, key.clone()).unwrap();
    overlay
        .insert_tombstone(coll_key(), 6, &RowIdentity::from_user_key("b"))
        .unwrap();
    overlay
        .insert_tombstone(coll_key(), 9, &RowIdentity::from_user_key("own"))
        .unwrap();
    let record = decode(&serialize(&overlay)[0]);
    assert_eq!(record.rows.len(), 1);
    assert_eq!(record.rows[0].surrogate, 6);
    assert_eq!(record.rows[0].prior_pk_msgpack, key);
    assert!(record.rows[0].image_msgpack.is_empty());
}

#[test]
fn a_truncate_precedes_the_rows_and_drops_their_base_keys() {
    let mut overlay = TxnOverlay::new();
    let key = nodedb_types::value_to_msgpack(&Value::String("c".into())).expect("key");
    overlay.note_base_pk(&coll_key(), 4, key).unwrap();
    overlay.mark_truncated(coll_key()).unwrap();
    overlay
        .insert_put(
            coll_key(),
            4,
            &RowIdentity::from_user_key("c"),
            body("c", 1),
        )
        .unwrap();
    let ops = serialize(&overlay);
    assert_eq!(ops.len(), 2);
    assert_eq!(ops[0].record_type, RecordType::ColumnarTruncate as u32);
    let record = decode(&ops[1]);
    assert!(record.rows[0].prior_pk_msgpack.is_empty());
}

#[test]
fn rows_emit_in_surrogate_order() {
    let mut overlay = TxnOverlay::new();
    for (s, id) in [(30, "c"), (10, "a"), (20, "b")] {
        overlay
            .insert_put(coll_key(), s, &RowIdentity::from_user_key(id), body(id, 1))
            .unwrap();
    }
    let record = decode(&serialize(&overlay)[0]);
    let order: Vec<u32> = record.rows.iter().map(|r| r.surrogate).collect();
    assert_eq!(order, vec![10, 20, 30]);
}

#[test]
fn a_small_budget_splits_staged_rows_into_bounded_sub_records() {
    let mut overlay = TxnOverlay::new();
    for s in 1..=24u32 {
        let id = format!("row_{s:02}_payload_padding");
        overlay
            .insert_put(
                coll_key(),
                s,
                &RowIdentity::from_user_key(&id),
                body(&id, s as i64),
            )
            .unwrap();
    }
    let ops = spill_serialize(&overlay, 256);
    assert!(ops.len() > 4, "expected split chunks, got {}", ops.len());
    let mut surrogates = Vec::new();
    for op in &ops {
        let rec = decode(op);
        assert_eq!(rec.collection, "m");
        surrogates.extend(rec.rows.iter().map(|r| r.surrogate));
    }
    assert_eq!(surrogates, (1..=24).collect::<Vec<_>>());
}

#[test]
fn pk_swap_splits_removals_before_inserts_and_replays_without_collision() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), schema());
    for (s, id, v) in [(1, "a", 1), (2, "b", 2), (3, "c", 3), (4, "d", 4)] {
        engine
            .insert_with_surrogate(
                &[Value::String(id.into()), Value::Integer(v)],
                Surrogate::new(s),
                1,
            )
            .expect("seed row");
    }
    core.columnar_engines.insert(coll_key(), engine);

    let pk_val = |k: &str| nodedb_types::value_to_msgpack(&Value::String(k.into())).unwrap();
    let mut overlay = TxnOverlay::new();
    // Swap a <-> b, delete c, move d -> e, insert c with new value.
    for (s, old_k, new_k, v) in [(1, "a", "b", 10), (2, "b", "a", 20), (4, "d", "e", 40)] {
        overlay.note_base_pk(&coll_key(), s, pk_val(old_k)).unwrap();
        overlay
            .insert_put(
                coll_key(),
                s,
                &RowIdentity::from_user_key(new_k),
                body(new_k, v),
            )
            .unwrap();
    }
    overlay.note_base_pk(&coll_key(), 3, pk_val("c")).unwrap();
    overlay
        .insert_tombstone(coll_key(), 3, &RowIdentity::from_user_key("c"))
        .unwrap();
    overlay
        .insert_put(
            coll_key(),
            5,
            &RowIdentity::from_user_key("c"),
            body("c", 50),
        )
        .unwrap();

    let ops = spill_serialize(&overlay, 256);
    assert!(ops.len() >= 4, "both phases split, got {} ops", ops.len());

    let mut saw_insert = false;
    for op in &ops {
        let rec = decode(op);
        for row in &rec.rows {
            if row.image_msgpack.is_empty() {
                assert!(!saw_insert, "all removals precede all inserts");
                assert!(!row.prior_pk_msgpack.is_empty());
            } else {
                saw_insert = true;
                assert!(row.prior_pk_msgpack.is_empty());
            }
        }
    }
    assert!(saw_insert);

    replay_chunks(&mut core, &ops);

    let engine = core.columnar_engines.get(&coll_key()).expect("engine");
    let mut live: Vec<(u32, String, i64)> = engine
        .scan_memtable_rows_with_surrogates()
        .map(|row| row.expect("read"))
        .filter_map(|(s, vals)| match (s, vals.as_slice()) {
            (Some(s), [Value::String(id), Value::Integer(v)]) => Some((s.as_u32(), id.clone(), *v)),
            _ => None,
        })
        .collect();
    live.sort_by_key(|row| row.0);
    assert_eq!(
        live,
        vec![
            (1, "b".to_string(), 10),
            (2, "a".to_string(), 20),
            (4, "e".to_string(), 40),
            (5, "c".to_string(), 50),
        ]
    );
}

#[test]
fn bitemporal_same_pk_stays_paired_while_displaced_keys_emit_first() {
    let bt_schema = ColumnarSchema::new(vec![
        ColumnDef::required("_ts_system", ColumnType::Int64),
        ColumnDef::required("_ts_valid_from", ColumnType::Int64),
        ColumnDef::required("_ts_valid_until", ColumnType::Int64),
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid bitemporal schema");
    let version = |ts: i64, id: &str, v: i64| {
        vec![
            Value::Integer(ts),
            Value::Integer(0),
            Value::Integer(i64::MAX),
            Value::String(id.into()),
            Value::Integer(v),
        ]
    };
    let pk_val = |k: &str| nodedb_types::value_to_msgpack(&Value::String(k.into())).unwrap();

    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let mut engine = nodedb_columnar::MutationEngine::new("m".to_string(), bt_schema.clone());
    for (s, ts, id, v) in [(1, 100, "a", 10), (2, 200, "b", 20), (3, 300, "c", 30)] {
        engine
            .insert_with_surrogate(&version(ts, id, v), Surrogate::new(s), ts)
            .expect("seed bitemporal row");
    }
    core.columnar_engines.insert(coll_key(), engine);

    let mut overlay = TxnOverlay::new();
    let stage_put = |ov: &mut TxnOverlay, s: u32, old: &str, new: &str, v: i64| {
        ov.note_base_pk(&coll_key(), s, pk_val(old)).unwrap();
        let raw = nodedb_types::value_to_msgpack(&Value::Array(version(0, new, v))).unwrap();
        ov.insert_put(coll_key(), s, &RowIdentity::from_user_key(new), raw)
            .unwrap();
    };
    stage_put(&mut overlay, 1, "a", "a", 11); // same-PK
    stage_put(&mut overlay, 2, "b", "d", 21); // key-changing
    overlay.note_base_pk(&coll_key(), 3, pk_val("c")).unwrap();
    overlay
        .insert_tombstone(coll_key(), 3, &RowIdentity::from_user_key("c"))
        .unwrap();
    let stamps = BTreeMap::from([(1, 1000), (2, 1000), (3, 1000)]);

    let ops = spill_serialize_with(&overlay, &bt_schema, Some(&stamps), 256);
    let all_rows: Vec<_> = ops.iter().flat_map(|op| decode(op).rows).collect();
    // Removals for s=2 and s=3 emit first (empty image); s=1 keeps prior_pk paired.
    assert_eq!(all_rows.len(), 4);
    assert!(all_rows[0].image_msgpack.is_empty() && all_rows[0].surrogate == 2);
    assert!(all_rows[1].image_msgpack.is_empty() && all_rows[1].surrogate == 3);
    assert_eq!(all_rows[2].surrogate, 1);
    assert_eq!(all_rows[2].prior_pk_msgpack, pk_val("a"));
    assert!(!all_rows[2].image_msgpack.is_empty());
    assert_eq!(all_rows[3].surrogate, 2);
    assert!(all_rows[3].prior_pk_msgpack.is_empty());

    replay_chunks(&mut core, &ops);
    let engine = core.columnar_engines.get(&coll_key()).expect("engine");
    let closed = |k: &str| {
        engine
            .closed_location(&nodedb_columnar::pk_index::encode_pk(&Value::String(
                k.into(),
            )))
            .is_some()
    };
    assert!(!closed("a"));
    assert!(closed("b"));
    assert!(closed("c"));
}

fn replay_chunks(core: &mut crate::data::executor::core_loop::CoreLoop, ops: &[RedoSubRecord]) {
    let (tombstones, floors) = (nodedb_wal::TombstoneSet::new(), TruncateFloors::default());
    for op in ops {
        let applied = core
            .try_replay_columnar_image(
                &op.payload,
                1,
                DatabaseId::DEFAULT,
                10,
                &tombstones,
                &floors,
            )
            .expect("recognized columnar_image");
        assert!(applied > 0);
    }
}
