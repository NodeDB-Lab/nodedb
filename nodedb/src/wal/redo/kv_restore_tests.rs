use super::*;

fn sample() -> KvRestoreRedo {
    KvRestoreRedo {
        collection: "sessions".into(),
        key: b"k".to_vec(),
        surrogate: 7,
        live: Some(KvRestoreLive {
            value: b"v2".to_vec(),
            expire_at_ms: 0,
            sys_from: 20,
        }),
        history: vec![KvRestoreVersion {
            sys_from: 10,
            sys_to: 20,
            value: b"v1".to_vec(),
            expire_at_ms: 0,
        }],
        reassert_at: Some(30),
        clone_copy: false,
    }
}

#[test]
fn a_restored_key_round_trips() {
    let bytes = sample().encode().expect("encode");
    assert_eq!(KvRestoreRedo::decode(&bytes), Some(sample()));
}

#[test]
fn a_restored_key_decodes_as_no_document_or_kv_put() {
    let bytes = sample().encode().expect("encode");
    assert!(crate::wal::DocumentPutRedo::decode(&bytes).is_none());
    assert!(crate::wal::DocumentDeleteRedo::decode(&bytes).is_none());
    let kv_put = zerompk::to_msgpack_vec(&(
        "kv_put",
        "c",
        b"k".to_vec(),
        b"v".to_vec(),
        0u64,
        None::<u64>,
        1u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .expect("encode kv put");
    assert!(KvRestoreRedo::decode(&kv_put).is_none());
}
