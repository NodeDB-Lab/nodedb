use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection};

fn put(surrogate: Surrogate) -> KvOp {
    KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    }
}

fn batch(surrogates: Vec<Surrogate>) -> KvOp {
    KvOp::BatchPut {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        entries: vec![
            (b"a".to_vec(), b"1".to_vec()),
            (b"b".to_vec(), b"2".to_vec()),
        ],
        entry_ttls_ms: vec![0, 0],
        intent: nodedb_physical::physical_plan::KvBatchIntent::Put,
        surrogates,
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    }
}

#[test]
fn an_unbound_row_write_is_refused_and_a_bound_one_passes() {
    assert!(matches!(
        refuse_unbound_kv_write(&put(Surrogate::ZERO)),
        Some(ErrorCode::RejectedPrevalidation { .. })
    ));
    assert!(refuse_unbound_kv_write(&put(Surrogate::new(4))).is_none());
}

#[test]
fn a_batch_needs_one_bound_surrogate_per_entry() {
    assert!(refuse_unbound_kv_write(&batch(vec![Surrogate::new(1), Surrogate::new(2)])).is_none());
    assert!(refuse_unbound_kv_write(&batch(vec![Surrogate::new(1), Surrogate::ZERO])).is_some());
    assert!(refuse_unbound_kv_write(&batch(vec![Surrogate::new(1)])).is_some());
}
