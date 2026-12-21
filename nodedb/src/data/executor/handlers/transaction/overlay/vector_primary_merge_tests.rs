use super::*;
use nodedb_types::{PayloadAtom, Value};

fn sidecar(owner: &str, score: i64) -> Vec<u8> {
    let mut fields = HashMap::new();
    fields.insert("id".to_string(), Value::String("r1".into()));
    fields.insert("owner".to_string(), Value::String(owner.into()));
    fields.insert("score".to_string(), Value::Integer(score));
    zerompk::to_msgpack_vec(&fields).expect("encode sidecar")
}

fn normalized(owner: &str, score: i64) -> Vec<u8> {
    sparse_row_to_native_doc(
        &StorageKey::for_surrogate(Surrogate::new(9)),
        &sidecar(owner, score),
        SparseBodyFormatRef::VectorSidecar,
        "id",
    )
    .expect("native sidecar")
    .1
}

#[test]
fn payload_filters_fold_field_case_and_read_sidecar_values() {
    let body = normalized("alice", 7);
    let eq = [PayloadAtom::Eq(
        "Owner".into(),
        Value::String("alice".into()),
    )];
    assert!(sidecar_passes_payload_filters(&body, &eq).expect("eval"));
    let miss = [PayloadAtom::Eq("owner".into(), Value::String("bob".into()))];
    assert!(!sidecar_passes_payload_filters(&body, &miss).expect("eval"));
    let range = [PayloadAtom::Range {
        field: "score".into(),
        low: Some(Value::Integer(5)),
        low_inclusive: true,
        high: None,
        high_inclusive: false,
    }];
    assert!(sidecar_passes_payload_filters(&body, &range).expect("eval"));
    assert!(sidecar_passes_payload_filters(&body, &[]).expect("empty filter admits"));
}

#[test]
fn staged_scan_body_is_the_normalized_sidecar() {
    let stored_sidecar = sidecar("carol", 1);
    let staged = StagedVectorRow {
        vector: vec![1.0, 0.0],
        sidecar: stored_sidecar.clone(),
    }
    .to_bytes()
    .expect("encode");
    let key = StorageKey::for_surrogate(Surrogate::new(9));
    let body = staged_vector_scan_body(
        SidecarRowShape::Normalized,
        &key,
        &staged,
        "id",
        Some("vec"),
    )
    .expect("decode");
    let doc = nodedb_types::object_msgpack::decode_object(&body).expect("native object");
    assert_eq!(doc.get("owner").and_then(|v| v.as_str()), Some("carol"));
    assert_eq!(doc.get("id").and_then(|v| v.as_str()), Some("r1"));
    assert_eq!(
        doc.get("vec"),
        Some(&Value::Array(vec![Value::Float(1.0), Value::Float(0.0)])),
        "a normalized staged row carries its staged vector"
    );
    assert_eq!(
        staged_vector_scan_body(SidecarRowShape::Stored, &key, &staged, "id", Some("vec"))
            .expect("decode"),
        stored_sidecar,
        "the stored shape is the sidecar byte-for-byte"
    );
    assert!(
        staged_vector_scan_body(SidecarRowShape::Normalized, &key, &[0xc1], "id", None).is_err()
    );
}
