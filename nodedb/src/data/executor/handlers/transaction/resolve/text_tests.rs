use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};
use nodedb_wal::record::RecordType;

#[test]
fn fts_index_resolves_to_an_fts_index_sub_record() {
    let op = TextOp::FtsIndexDoc {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        surrogate: Surrogate::new(7),
        fields: vec![("body".to_string(), "hello world".to_string())],
        provenance: None,
    };
    let mut ops: Vec<crate::wal::RedoSubRecord> = Vec::new();
    serialize_text_op(&op, &mut ops).expect("resolve fts index");
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].record_type, RecordType::FtsIndex as u32);
}
