use super::*;

#[test]
fn only_a_crdt_document_delete_takes_this_path() {
    let delete = PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: nodedb_types::QualifiedCollection::from_stored(
            DatabaseId::DEFAULT,
            "c".to_string(),
        )
        .expect("bare name"),
        document_id: "a".to_string(),
        surrogate: None,
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_crdt_doc_delete(&delete));
    let delete_many = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: nodedb_types::QualifiedCollection::from_stored(
            DatabaseId::DEFAULT,
            "c".to_string(),
        )
        .expect("bare name"),
        targets: vec![
            nodedb_physical::physical_plan::CrdtDeleteTarget {
                document_id: "a".to_string(),
                surrogate: None,
            },
            nodedb_physical::physical_plan::CrdtDeleteTarget {
                document_id: "b".to_string(),
                surrogate: Some(nodedb_types::Surrogate::new(2)),
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(is_crdt_doc_delete(&delete_many));
    let read = PhysicalPlan::Crdt(CrdtOp::Read {
        collection: nodedb_types::QualifiedCollection::from_stored(
            DatabaseId::DEFAULT,
            "c".to_string(),
        )
        .expect("bare name"),
        document_id: "a".to_string(),
    });
    assert!(!is_crdt_doc_delete(&read));
}
