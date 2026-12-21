use super::*;
use nodedb_physical::physical_plan::CrdtWriteVerb;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};
use nodedb_wal::record::RecordType;

#[test]
fn doc_upsert_resolves_to_a_crdt_doc_op_sub_record() {
    let op = CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "n1".to_string(),
        fields: nodedb_physical::physical_plan::encode_fields_body(
            &std::collections::HashMap::from([(
                "title".to_string(),
                nodedb_types::Value::String("a".into()),
            )]),
        )
        .expect("fields body encodes"),
        surrogate: Surrogate::new(5),
        partial: false,
        verb: CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_crdt_op(&op, &mut ops).expect("resolve crdt doc upsert");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::CrdtDocOp as u32);
}

#[test]
fn raw_delta_apply_is_refused() {
    let op = CrdtOp::Apply {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "n1".to_string(),
        delta: vec![1],
        peer_id: 1,
        mutation_id: 1,
        surrogate: Surrogate::new(5),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    assert!(serialize_crdt_op(&op, &mut ops).is_err());
    assert!(ops.is_empty());
}
