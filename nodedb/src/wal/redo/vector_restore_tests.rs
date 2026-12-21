use super::*;

fn sample() -> VectorRestoreRedo {
    VectorRestoreRedo {
        collection: "docs".into(),
        field_name: "emb".into(),
        surrogate: 3,
        dim: 2,
        multi: false,
        ended: vec![VectorRestoreNode {
            vector: vec![1.0, 0.0],
            sys_from: 10,
            sys_to: 20,
        }],
        live: Some(VectorRestoreLive {
            vectors: vec![vec![0.0, 1.0]],
            sys_from: 20,
        }),
        end_live_at: Some(10),
        vector_primary: true,
        sidecar: vec![
            VectorSidecarVersion {
                sys_from: 10,
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                body: Some(vec![0x80]),
            },
            VectorSidecarVersion {
                sys_from: 20,
                valid_from_ms: 0,
                valid_until_ms: 0,
                body: None,
            },
        ],
        primary_index: Some(VectorRestoreIndex {
            quantization: nodedb_types::VectorQuantization::default(),
            storage_dtype: nodedb_types::VectorStorageDtype::F32,
            payload_indexes: vec![("tag".into(), nodedb_types::PayloadIndexKind::Equality)],
        }),
        clone_copy_at: Some(20),
    }
}

#[test]
fn a_restored_row_round_trips() {
    let bytes = sample().encode().expect("encode");
    assert_eq!(VectorRestoreRedo::decode(&bytes), Some(sample()));
}

#[test]
fn a_vector_put_tuple_is_no_restored_row() {
    let put = zerompk::to_msgpack_vec(&(
        "docs".to_string(),
        vec![1.0f32, 0.0],
        2usize,
        "emb".to_string(),
        3u32,
        Option::<u8>::None,
    ))
    .expect("encode");
    assert!(VectorRestoreRedo::decode(&put).is_none());
}
