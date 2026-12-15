use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn kv_key(op: KvOp) -> LockKey {
    kv_point_key(&op).expect("expected a lock key for this KV op")
}

#[test]
fn kv_incr_yields_kv_lock_key() {
    assert_eq!(
        kv_key(KvOp::Incr {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            key: b"k1".to_vec(),
            delta: 1,
            ttl_ms: 0,
            ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
            surrogate: Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        }),
        LockKey::Kv {
            collection: Arc::from("counters"),
            key: Arc::from(b"k1".as_slice()),
        }
    );
}

#[test]
fn kv_incr_float_yields_kv_lock_key() {
    assert_eq!(
        kv_key(KvOp::IncrFloat {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            key: b"k1".to_vec(),
            delta: "1.5".into(),
            surrogate: Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
        }),
        LockKey::Kv {
            collection: Arc::from("counters"),
            key: Arc::from(b"k1".as_slice()),
        }
    );
}

#[test]
fn kv_cas_yields_kv_lock_key() {
    assert_eq!(
        kv_key(KvOp::Cas {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            key: b"k1".to_vec(),
            expected: vec![],
            new_value: vec![],
            surrogate: Surrogate::new(1),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        }),
        LockKey::Kv {
            collection: Arc::from("counters"),
            key: Arc::from(b"k1".as_slice()),
        }
    );
}

#[test]
fn kv_get_set_yields_kv_lock_key() {
    assert_eq!(
        kv_key(KvOp::GetSet {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            key: b"k1".to_vec(),
            new_value: vec![],
            surrogate: Surrogate::new(1),
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        }),
        LockKey::Kv {
            collection: Arc::from("counters"),
            key: Arc::from(b"k1".as_slice()),
        }
    );
}

#[test]
fn kv_field_set_yields_kv_lock_key() {
    assert_eq!(
        kv_key(KvOp::FieldSet {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            key: b"k1".to_vec(),
            updates: vec![],
            surrogate: Surrogate::new(1),
            if_present: false,
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        }),
        LockKey::Kv {
            collection: Arc::from("counters"),
            key: Arc::from(b"k1".as_slice()),
        }
    );
}

#[test]
fn kv_batch_put_stays_unfenced() {
    assert_eq!(
        kv_point_key(&KvOp::BatchPut {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            entries: vec![(b"k1".to_vec(), vec![]), (b"k2".to_vec(), vec![])],
            entry_ttls_ms: vec![0, 0],
            intent: nodedb_physical::physical_plan::KvBatchIntent::Put,
            surrogates: vec![],
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        }),
        None
    );
}

#[test]
fn kv_multi_key_delete_stays_unfenced() {
    assert_eq!(
        kv_point_key(&KvOp::Delete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
            keys: vec![b"k1".to_vec(), b"k2".to_vec()],
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        None
    );
}

#[test]
fn document_upsert_yields_surrogate_lock_key() {
    assert_eq!(
        document_point_key(&DocumentOp::Upsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".to_owned(),
            value: vec![],
            on_conflict_updates: vec![],
            surrogate: Surrogate::new(7),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            valid_time: None,
            on_conflict_valid_time: Default::default(),
        }),
        Some(LockKey::Surrogate {
            collection: Arc::from("docs"),
            surrogate: 7,
        })
    );
}
