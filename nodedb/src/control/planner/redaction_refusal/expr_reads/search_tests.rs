// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{UpdateValue, VectorDirectRow, VectorDirectWriteIntent};
use nodedb_query::expr::SqlExpr;
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "docs")
}

fn copy_secret() -> Vec<(String, UpdateValue)> {
    vec![(
        "note".to_string(),
        UpdateValue::Expr(SqlExpr::Column("secret".into())),
    )]
}

fn reads_of(op: &VectorOp) -> NodeReads {
    let mut out = NodeReads::default();
    vector_reads(op, &mut out).expect("reads");
    out
}

/// A direct write by key answers whether the key exists, and a conflict
/// assignment copies a stored column.
#[test]
fn a_vector_primary_write_by_key_reads_the_key() {
    let insert = VectorOp::DirectInsert {
        collection: collection(),
        field: "emb".into(),
        surrogate: Surrogate(1),
        pk_bytes: b"k1".to_vec(),
        vector: vec![1.0],
        payload: Vec::new(),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
    };
    assert!(reads_of(&insert).key_lookup);

    let batch = VectorOp::DirectBatchWrite {
        collection: collection(),
        field: "emb".into(),
        intent: VectorDirectWriteIntent::Upsert,
        rows: vec![VectorDirectRow {
            surrogate: Surrogate(1),
            pk_bytes: b"k1".to_vec(),
            vector: vec![1.0],
            payload: Vec::new(),
        }],
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: copy_secret(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let reads = reads_of(&VectorOp::ResolveDirectWrite(Box::new(batch)));
    assert!(reads.key_lookup);
    assert_eq!(
        reads.reads,
        [("secret".to_string(), Clause::Assignment)],
        "the conflict assignment"
    );

    let delete = |targets| VectorOp::DirectDelete {
        collection: collection(),
        field: "emb".into(),
        targets,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let by_key = delete(VectorWriteTargets::Surrogates(vec![Surrogate(1)]));
    assert!(reads_of(&by_key).key_lookup);
    let every_row = delete(VectorWriteTargets::Predicate(Vec::new()));
    assert!(reads_of(&every_row).is_empty());
}
