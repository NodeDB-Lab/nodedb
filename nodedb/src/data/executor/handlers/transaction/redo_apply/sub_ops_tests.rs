use super::*;
use nodedb_types::sync::wire::SyncProvenance;

fn sub(record_type: RecordType, payload: Vec<u8>) -> RedoSubRecord {
    RedoSubRecord {
        record_type: record_type as u32,
        payload,
    }
}

#[test]
fn document_and_kv_shapes_decode_to_their_own_kind_only() {
    // A redo carries every document write stamped.
    let doc_put = zerompk::to_msgpack_vec(&(
        "docs",
        "d1",
        vec![1u8, 2],
        None::<SyncProvenance>,
        7u32,
        40i64,
        i64::MIN,
        i64::MAX,
    ))
    .expect("encode doc put");
    let doc_delete = zerompk::to_msgpack_vec(&("docs", "d2", None::<SyncProvenance>, 8u32, 41i64))
        .expect("encode doc delete");
    let kv_put = zerompk::to_msgpack_vec(&(
        "kv_put",
        "kvs",
        b"k".to_vec(),
        b"v".to_vec(),
        0u64,
        None::<u64>,
        9u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .expect("encode kv put");
    let kv_delete = zerompk::to_msgpack_vec(&("kv_delete", "kvs", vec![b"k".to_vec()]))
        .expect("encode kv delete");
    let ops = vec![
        sub(RecordType::Put, doc_put),
        sub(RecordType::Delete, doc_delete),
        sub(RecordType::Put, kv_put),
        sub(RecordType::Delete, kv_delete),
    ];

    let docs = document_ops(&ops);
    assert_eq!(docs.len(), 2);
    assert_eq!(docs[0].surrogate(), 7);
    assert!(matches!(docs[1], RedoDocOp::Delete { surrogate: 8, .. }));

    let kvs = kv_ops(&ops);
    assert_eq!(kvs.len(), 2);
    assert!(matches!(&kvs[0], RedoKvOp::Put { key, .. } if key == b"k"));
    assert!(matches!(&kvs[1], RedoKvOp::Delete { keys, .. } if keys.len() == 1));
}

#[test]
fn bitemporal_document_put_decodes_with_its_value() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(
        "docs",
        "d1",
        vec![5u8],
        prov,
        3u32,
        10i64,
        i64::MIN,
        i64::MAX,
    ))
    .expect("encode bitemporal put");
    let docs = document_ops(&[sub(RecordType::Put, payload)]);
    assert!(matches!(
        &docs[0],
        RedoDocOp::Put { value, surrogate: 3, .. } if value == &vec![5u8]
    ));
}

#[test]
fn bitemporal_document_delete_decodes_as_a_delete() {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&("docs", "d1", prov, 4u32, 77i64))
        .expect("encode bitemporal delete");
    let docs = document_ops(&[sub(RecordType::Delete, payload)]);
    assert!(matches!(docs[0], RedoDocOp::Delete { surrogate: 4, .. }));
}

#[test]
fn a_label_op_round_trips() {
    let op = RedoLabelOp {
        node_id: "n1".into(),
        labels: vec!["Person".into(), "Admin".into()],
        is_set: false,
    };
    let bytes = zerompk::to_msgpack_vec(&op).expect("encode");
    let back: RedoLabelOp = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back, op);
}
