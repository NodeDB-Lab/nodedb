use super::*;
use crate::wal::DocumentPutRedo;

/// A copied document row installs at its source version's stamps.
#[test]
fn a_document_copy_keeps_the_source_stamp() {
    let stamp = DocVersionStamp {
        sys_from: 1_793_457_000_000_000_007,
        valid_from_ms: 10,
        valid_until_ms: 20,
    };
    let part = DocCopy {
        document_id: "p1".into(),
        pk_bytes: b"p1".to_vec(),
        target_surrogate: Surrogate::new(9),
        body: vec![0x80],
        stamp,
        vectors: Vec::new(),
        vector_primary: None,
    }
    .record_part("db1:products", "products")
    .expect("record part");
    assert_eq!(part.ops.len(), 1);
    let put = DocumentPutRedo::decode(&part.ops[0].payload).expect("a document put");
    let carried = put.stamp.expect("a stamped put");
    assert_eq!(
        (
            carried.sys_from,
            carried.valid_from_ms,
            carried.valid_until_ms
        ),
        (stamp.sys_from, stamp.valid_from_ms, stamp.valid_until_ms)
    );
    assert_eq!(put.surrogate, 9);
    assert!(
        put.clone_copy,
        "a copy installs only where the row holds no version"
    );
    assert_eq!(part.identity.surrogate, Surrogate::new(9));
}

fn nodes(field_name: &str, vector: Vec<f32>, sys_from: i64) -> CopiedVectorNodes {
    CopiedVectorNodes {
        field_name: field_name.into(),
        vectors: vec![vector],
        sys_from,
        multi: false,
    }
}

/// A document row with a vector index copies as its document put and
/// its node, both under the target surrogate and gated on the source
/// version.
#[test]
fn a_document_copy_carries_its_vector_nodes() {
    let stamp = DocVersionStamp {
        sys_from: 500,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
    };
    let part = DocCopy {
        document_id: "p1".into(),
        pk_bytes: b"p1".to_vec(),
        target_surrogate: Surrogate::new(9),
        body: vec![0x80],
        stamp,
        vectors: vec![nodes("emb", vec![1.0, 0.0], 400)],
        vector_primary: None,
    }
    .record_part("db1:docs", "docs")
    .expect("record part");
    assert_eq!(part.ops.len(), 2);
    assert!(DocumentPutRedo::decode(&part.ops[0].payload).is_some());
    let row = VectorRestoreRedo::decode(&part.ops[1].payload).expect("a vector row");
    assert_eq!(
        (row.field_name.as_str(), row.surrogate, row.dim),
        ("emb", 9, 2)
    );
    let live = row.live.expect("a live node");
    assert_eq!((live.vectors, live.sys_from), (vec![vec![1.0, 0.0]], 400));
    assert!(row.sidecar.is_empty());
    assert_eq!(row.primary_index, None);
    assert_eq!(row.clone_copy_at, Some(500));
    assert!(!row.vector_primary);
}

/// A vector-primary row copies as one vector row: its primary node and
/// its stored sidecar at the source stamps. No document put carries the
/// sidecar.
#[test]
fn a_vector_primary_copy_carries_its_sidecar_with_its_node() {
    let stamp = DocVersionStamp {
        sys_from: 500,
        valid_from_ms: 10,
        valid_until_ms: 20,
    };
    let settings = VectorRestoreIndex {
        quantization: nodedb_types::VectorQuantization::default(),
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: vec![("tag".into(), nodedb_types::PayloadIndexKind::Equality)],
    };
    let sidecar = vec![0x81, 0xa3, b't', b'a', b'g', 0x92, 0x04, 0xa1, b'a'];
    let part = DocCopy {
        document_id: "v1".into(),
        pk_bytes: b"v1".to_vec(),
        target_surrogate: Surrogate::new(3),
        body: sidecar.clone(),
        stamp,
        vectors: vec![nodes("emb", vec![1.0, 0.0, 0.0], 500)],
        vector_primary: Some(VectorPrimaryCopy {
            field_name: "emb".into(),
            dim: 3,
            settings: settings.clone(),
        }),
    }
    .record_part("db1:vp", "vp")
    .expect("record part");
    assert_eq!(part.ops.len(), 1);
    assert_eq!(part.ops[0].record_type, RecordType::VectorPut as u32);
    let row = VectorRestoreRedo::decode(&part.ops[0].payload).expect("a vector row");
    assert!(row.vector_primary);
    assert_eq!(row.primary_index, Some(settings));
    assert_eq!(
        row.sidecar,
        vec![VectorSidecarVersion {
            sys_from: 500,
            valid_from_ms: 10,
            valid_until_ms: 20,
            body: Some(sidecar),
        }]
    );
    assert_eq!(
        row.live.map(|live| live.vectors),
        Some(vec![vec![1.0, 0.0, 0.0]])
    );
    assert_eq!(row.clone_copy_at, Some(500));
}

/// A copied KV key installs its live row at its source ordinal, with its
/// source expiry.
#[test]
fn a_kv_copy_keeps_the_source_stamp() {
    let stamp = KvVersionStamp {
        sys_from: 1_793_457_000_000_000_011,
        expire_at_ms: 77,
    };
    let part = KvCopy {
        key: b"p1".to_vec(),
        target_surrogate: Surrogate::new(4),
        value: b"v".to_vec(),
        stamp,
    }
    .record_part("db1:products", "products")
    .expect("record part");
    let restored = KvRestoreRedo::decode(&part.ops[0].payload).expect("a restored key");
    let live = restored.live.expect("a live row");
    assert_eq!((live.sys_from, live.expire_at_ms), (stamp.sys_from, 77));
    assert_eq!(live.value, b"v");
    assert!(restored.history.is_empty());
    assert_eq!(restored.reassert_at, None);
    assert!(
        restored.clone_copy,
        "a copy installs only where the key holds no version"
    );
}
