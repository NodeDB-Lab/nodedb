use super::*;
use crate::wal::manager::{NO_APPLY_KEY, WalManager};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

#[test]
fn resolve_expiry_guards_against_overflow() {
    assert_eq!(resolve_expiry(0, Some(u64::MAX)).unwrap(), (None, None));
    assert_eq!(
        resolve_expiry(10, Some(u64::MAX - 10)).unwrap(),
        (Some(u64::MAX - 10), Some(u64::MAX))
    );
    assert!(matches!(
        resolve_expiry(1, Some(u64::MAX)),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));
    assert!(matches!(
        resolve_expiry(u64::MAX, None),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));
}

#[test]
fn wal_append_kv_op_rejects_ttl_overflow_before_appending() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("kv.wal")).expect("open wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let col = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");
    let tid = TenantId::new(1);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    let put_op = KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: col.clone(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: i64::MAX as u64,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    let err = wal_append_kv_op(appender, tid, vs, db, &put_op, Some(i64::MAX as u64 + 2))
        .expect_err("overflowing Put TTL must be rejected");
    assert!(matches!(err, crate::Error::NumericValueOutOfRange { .. }));

    let put_u64_max = KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: col.clone(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: u64::MAX,
        surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    };
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    assert!(matches!(
        wal_append_kv_op(appender, tid, vs, db, &put_u64_max, None),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));

    let expire_op = KvOp::Expire {
        collection: col,
        key: b"k".to_vec(),
        ttl_ms: 1,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    assert!(matches!(
        wal_append_kv_op(appender, tid, vs, db, &expire_op, Some(u64::MAX)),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));

    let expire_u64_max = KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        ttl_ms: u64::MAX,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    assert!(matches!(
        wal_append_kv_op(appender, tid, vs, db, &expire_u64_max, None),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));

    wal.sync().expect("sync");
    assert!(wal.replay().expect("replay").is_empty());

    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let expire_boundary = KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "cache"),
        key: b"k".to_vec(),
        ttl_ms: 10,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let outcome = wal_append_kv_op(appender, tid, vs, db, &expire_boundary, Some(u64::MAX - 10))
        .expect("exact u64::MAX boundary succeeds");
    assert_eq!(outcome.resolved_now_ms, Some(u64::MAX - 10));
    assert!(outcome.lsn.is_some());
}

#[test]
fn wal_append_kv_op_preserves_now_override_for_delta_and_resolved_writes() {
    use nodedb_physical::physical_plan::{KvCounterShape, KvResolvedMutation};

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("kv_delta.wal")).expect("open wal");
    let col = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");
    let tid = TenantId::new(1);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;
    let leader_ms = 55_555u64;

    let ops = vec![
        KvOp::Cas {
            collection: col.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k".to_vec(),
            expected: b"a".to_vec(),
            new_value: b"b".to_vec(),
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
        KvOp::IncrFloat {
            collection: col.clone(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k".to_vec(),
            delta: "1.0".into(),
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            shape: KvCounterShape::Raw,
        },
        KvOp::Persist {
            collection: col.clone(),
            key: b"k".to_vec(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
        KvOp::ResolvedWrite {
            mutations: vec![KvResolvedMutation::Persist {
                collection: col,
                key: b"k".to_vec(),
                precondition: None,
            }],
            response_payload: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        },
    ];

    for op in &ops {
        let appender = wal
            .appender(NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User);
        let outcome =
            wal_append_kv_op(appender, tid, vs, db, op, Some(leader_ms)).expect("append succeeds");
        assert!(outcome.lsn.is_some());
        assert_eq!(outcome.resolved_now_ms, Some(leader_ms));
    }
}

#[test]
fn resolved_write_validates_all_mutations_before_appending() {
    use nodedb_physical::physical_plan::KvResolvedMutation;

    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("kv_batch.wal")).expect("open wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let col = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");
    let tid = TenantId::new(1);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    let op = KvOp::ResolvedWrite {
        mutations: vec![
            KvResolvedMutation::Put {
                collection: col.clone(),
                key: b"ok".to_vec(),
                value: b"v".to_vec(),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(1),
                precondition: None,
                expected_expire_at_ms: None,
            },
            KvResolvedMutation::Put {
                collection: col,
                key: b"too_big".to_vec(),
                value: vec![0u8; nodedb_types::MAX_ROW_IMAGE_BYTES + 1],
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(2),
                precondition: None,
                expected_expire_at_ms: None,
            },
        ],
        response_payload: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    assert!(wal_append_kv_op(appender, tid, vs, db, &op, None).is_err());
    wal.sync().expect("sync");
    assert!(
        wal.replay().expect("replay").is_empty(),
        "failed batch must not leave the earlier mutation in the WAL"
    );
}

#[test]
fn put_with_provenance_does_not_orphan_sync_mark_on_ttl_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("kv_sync.wal")).expect("open wal");
    let appender = wal
        .appender(NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User);
    let col = QualifiedCollection::new(DatabaseId::DEFAULT, "cache");
    let op = KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: col,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: u64::MAX,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: Some(nodedb_types::sync::wire::SyncProvenance {
            producer_id: 1,
            epoch: 1,
            stream_id: 2,
            seq: 3,
        }),
    };
    assert!(matches!(
        wal_append_kv_op(
            appender,
            TenantId::new(1),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &op,
            None,
        ),
        Err(crate::Error::NumericValueOutOfRange { .. })
    ));
    wal.sync().expect("sync");
    assert!(
        wal.replay().expect("replay").is_empty(),
        "failed Put must not leave an orphaned SyncSeqAdvance record"
    );
}
