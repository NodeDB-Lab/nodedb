use std::collections::HashMap;

use nodedb_types::columnar::ColumnarImageWalRow;
use nodedb_types::sync::wire::SyncProvenance;

use super::*;

const FLOOR: i64 = 1_000;

fn record(ops: Vec<RedoSubRecord>) -> RedoRecord {
    RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

fn sub(record_type: RecordType, payload: Vec<u8>) -> RedoSubRecord {
    RedoSubRecord {
        record_type: record_type as u32,
        payload,
    }
}

fn doc_put(sys_from: i64) -> RedoSubRecord {
    let none: Option<SyncProvenance> = None;
    sub(
        RecordType::Put,
        zerompk::to_msgpack_vec(&("c", "d1", vec![7u8], none, 3u32, sys_from, 5i64, 9i64))
            .expect("encode"),
    )
}

fn doc_delete(sys_from: i64) -> RedoSubRecord {
    let none: Option<SyncProvenance> = None;
    sub(
        RecordType::Delete,
        zerompk::to_msgpack_vec(&("c", "d1", none, 3u32, sys_from)).expect("encode"),
    )
}

fn edge_put(system_from: i64, applied: Option<i64>) -> RedoSubRecord {
    sub(
        RecordType::Put,
        zerompk::to_msgpack_vec(&EdgePutRedo {
            collection: "g".into(),
            src_id: "a".into(),
            label: "L".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: 1,
            dst_surrogate: 2,
            system_from: Some(system_from),
            applied,
            valid_from_ms: None,
            valid_until_ms: None,
        })
        .expect("encode"),
    )
}

#[test]
fn a_document_stamp_below_the_floor_rises_to_it() {
    let mut redo = record(vec![doc_put(400), doc_delete(500)]);
    assert!(redo.raise_stamps_to(FLOOR).expect("raise"));
    let put = DocumentPutRedo::decode(&redo.ops[0].payload).expect("put");
    let stamp = put.stamp.expect("stamped");
    assert_eq!(stamp.sys_from, FLOOR);
    assert_eq!((stamp.valid_from_ms, stamp.valid_until_ms), (5, 9));
    assert_eq!((put.collection.as_str(), put.surrogate), ("c", 3));
    assert_eq!(put.value, vec![7u8]);
    let delete = DocumentDeleteRedo::decode(&redo.ops[1].payload).expect("delete");
    assert_eq!(delete.sys_from, Some(FLOOR));
}

#[test]
fn a_stamp_at_or_above_the_floor_stays() {
    let ops = vec![doc_put(FLOOR), doc_delete(FLOOR + 3)];
    let mut redo = record(ops.clone());
    assert!(!redo.raise_stamps_to(FLOOR).expect("raise"));
    assert_eq!(redo.ops, ops, "nothing re-encoded");
}

#[test]
fn an_unstamped_record_stays() {
    let none: Option<SyncProvenance> = None;
    let kv_put = sub(
        RecordType::Put,
        zerompk::to_msgpack_vec(&(
            "kv_put",
            "c",
            vec![1u8],
            vec![2u8],
            0u64,
            None::<u64>,
            4u32,
            Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
        ))
        .expect("encode"),
    );
    let plain_put = sub(
        RecordType::Put,
        zerompk::to_msgpack_vec(&("c", "d1", vec![7u8], none, 3u32)).expect("encode"),
    );
    let ops = vec![kv_put, plain_put];
    let mut redo = record(ops.clone());
    assert!(!redo.raise_stamps_to(FLOOR).expect("raise"));
    assert_eq!(redo.ops, ops);
}

/// Skipping a damaged record leaves its stamp below the floor, so a read
/// cut at the floor misses the version. Each stamped kind refuses instead.
#[test]
fn a_stamped_kind_that_does_not_decode_is_refused() {
    let garbage = vec![0xc1, 0x00];
    let image_tag_only = {
        let mut bytes = vec![0x84];
        let tag = zerompk::to_msgpack_vec(&("kind", COLUMNAR_IMAGE_KIND)).expect("encode");
        bytes.extend_from_slice(&tag[1..]);
        bytes
    };
    for sub_record in [
        sub(RecordType::Put, garbage.clone()),
        sub(RecordType::Delete, garbage.clone()),
        sub(RecordType::GraphNodeLabelSet, garbage.clone()),
        sub(RecordType::GraphNodeLabelRemove, garbage.clone()),
        sub(RecordType::ColumnarTruncate, garbage.clone()),
        sub(RecordType::TimeseriesBatch, image_tag_only),
    ] {
        let mut redo = record(vec![sub_record.clone()]);
        assert!(
            matches!(
                redo.raise_stamps_to(FLOOR),
                Err(crate::Error::Serialization { .. })
            ),
            "{sub_record:?}"
        );
    }
}

/// The encoded image opens the way the corruption test assumes.
#[test]
fn a_columnar_image_opens_with_its_kind_tag() {
    let image = zerompk::to_msgpack_vec(&ColumnarImageWalRecord {
        kind: COLUMNAR_IMAGE_KIND.to_string(),
        collection: "m".into(),
        schema_bytes: Vec::new(),
        rows: Vec::new(),
    })
    .expect("encode");
    assert!(opens_as_columnar_image(&image).expect("sniff"));
}

/// A KV sub-record and a plain timeseries batch stamp at their apply.
#[test]
fn a_kv_delete_and_a_plain_timeseries_batch_stay() {
    let kv_delete = sub(
        RecordType::Delete,
        zerompk::to_msgpack_vec(&("kv_delete", "c", vec![vec![1u8]])).expect("encode"),
    );
    let batch = sub(RecordType::TimeseriesBatch, b"metric v=1".to_vec());
    let ops = vec![kv_delete, batch];
    let mut redo = record(ops.clone());
    assert!(!redo.raise_stamps_to(FLOOR).expect("raise"));
    assert_eq!(redo.ops, ops);
}

#[test]
fn an_edge_version_rises_and_keeps_its_applied_ordinal_only_while_it_differs() {
    let mut redo = record(vec![edge_put(400, None), edge_put(1_500, Some(600))]);
    assert!(redo.raise_stamps_to(FLOOR).expect("raise"));
    let below: EdgePutRedo = zerompk::from_msgpack(&redo.ops[0].payload).expect("edge");
    assert_eq!((below.system_from, below.applied), (Some(FLOOR), None));
    let raised: EdgePutRedo = zerompk::from_msgpack(&redo.ops[1].payload).expect("edge");
    assert_eq!(
        (raised.system_from, raised.applied),
        (Some(1_500), Some(FLOOR)),
        "a version raised above an earlier write applies at the floor"
    );
}

#[test]
fn a_node_label_and_a_columnar_truncate_rise() {
    let label = NodeLabelRedo {
        node_id: "n".into(),
        labels: vec!["L".into()],
        system_from: Some(10),
        exact: false,
    };
    let truncate = ColumnarTruncateWalRecord {
        collection: "m".into(),
        system_from: Some(20),
        erase_history: false,
        provenance: None,
    };
    let mut redo = record(vec![
        sub(
            RecordType::GraphNodeLabelSet,
            label.encode().expect("encode"),
        ),
        sub(
            RecordType::ColumnarTruncate,
            zerompk::to_msgpack_vec(&truncate).expect("encode"),
        ),
    ]);
    assert!(redo.raise_stamps_to(FLOOR).expect("raise"));
    let label: NodeLabelRedo = zerompk::from_msgpack(&redo.ops[0].payload).expect("label");
    assert_eq!(label.system_from, Some(FLOOR));
    let truncate: ColumnarTruncateWalRecord =
        zerompk::from_msgpack(&redo.ops[1].payload).expect("truncate");
    assert_eq!(truncate.system_from, Some(FLOOR));
}

#[test]
fn a_columnar_image_row_rises_with_its_system_time_column() {
    let mut columns = HashMap::new();
    columns.insert(TS_SYSTEM.to_string(), Value::Integer(300));
    columns.insert("v".to_string(), Value::Integer(42));
    let image = nodedb_types::value_to_msgpack(&Value::Object(columns)).expect("image");
    let record_bytes = zerompk::to_msgpack_vec(&ColumnarImageWalRecord {
        kind: COLUMNAR_IMAGE_KIND.to_string(),
        collection: "m".into(),
        schema_bytes: Vec::new(),
        rows: vec![
            ColumnarImageWalRow {
                surrogate: 1,
                prior_pk_msgpack: Vec::new(),
                image_msgpack: image,
                system_from: Some(300),
            },
            ColumnarImageWalRow {
                surrogate: 2,
                prior_pk_msgpack: vec![1],
                image_msgpack: Vec::new(),
                system_from: Some(FLOOR + 1),
            },
        ],
    })
    .expect("encode");
    let mut redo = record(vec![sub(RecordType::TimeseriesBatch, record_bytes)]);
    assert!(redo.raise_stamps_to(FLOOR).expect("raise"));
    let raised: ColumnarImageWalRecord =
        zerompk::from_msgpack(&redo.ops[0].payload).expect("image record");
    assert_eq!(raised.rows[0].system_from, Some(FLOOR));
    assert_eq!(
        raised.rows[1].system_from,
        Some(FLOOR + 1),
        "above the floor"
    );
    let Value::Object(columns) =
        nodedb_types::value_from_msgpack(&raised.rows[0].image_msgpack).expect("decode")
    else {
        panic!("image is a column object");
    };
    assert_eq!(columns.get(TS_SYSTEM), Some(&Value::Integer(FLOOR)));
    assert_eq!(columns.get("v"), Some(&Value::Integer(42)));
}
