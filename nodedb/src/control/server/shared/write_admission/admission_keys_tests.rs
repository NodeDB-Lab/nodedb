use std::sync::Arc;

use nodedb_physical::physical_plan::{ColumnarInsertIntent, CrdtOp};
use nodedb_physical::physical_plan::{DocumentResolvedMutation, KvResolvedMutation};

use crate::control::cluster::calvin::scheduler::lock_manager::{LockManager, TxnId};
use nodedb_types::{QualifiedCollection, Surrogate};

use super::*;

fn qualified(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn coll(name: &str) -> LockKey {
    LockKey::Collection {
        collection: Arc::from(qualified(name).as_str()),
    }
}

fn surrogate_key(name: &str, surrogate: u32) -> LockKey {
    LockKey::Surrogate {
        collection: Arc::from(qualified(name).as_str()),
        surrogate,
    }
}

fn kv_key(name: &str, key: &[u8]) -> LockKey {
    LockKey::Kv {
        collection: Arc::from(qualified(name).as_str()),
        key: Arc::from(key),
    }
}

/// The keys of `plan`, with no UNIQUE claim lookup.
fn keys_of(plan: &PhysicalPlan) -> (BTreeMap<LockKey, LockMode>, bool) {
    let (sets, sequenced) = plan_key_sets(plan).expect("key sets");
    (expand_write_key_sets(&sets), sequenced)
}

fn doc_insert(id: &str, surrogate: u32) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: qualified("docs"),
        document_id: id.to_owned(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(surrogate),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// A point write locks its row `Exclusive`, by surrogate and by row id,
/// and its collection `Intent`.
#[test]
fn a_point_write_locks_its_row_and_announces_its_collection() {
    let (keys, sequenced) = keys_of(&doc_insert("x", 17));
    assert!(sequenced);
    assert_eq!(keys.get(&coll("docs")), Some(&LockMode::Intent));
    assert_eq!(
        keys.get(&surrogate_key("docs", 17)),
        Some(&LockMode::Exclusive)
    );
    assert_eq!(keys.get(&kv_key("docs", b"x")), Some(&LockMode::Exclusive));
    assert_eq!(keys.len(), 3);
}

/// A batch insert locks every row it inserts and its collection
/// `Intent`.
#[test]
fn a_batch_insert_locks_each_row() {
    let plan = PhysicalPlan::Document(DocumentOp::BatchInsert {
        collection: qualified("docs"),
        documents: vec![("a".to_owned(), Vec::new()), ("b".to_owned(), Vec::new())],
        if_absent: false,
        surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_times: vec![Default::default(); 2],
    });
    let (keys, sequenced) = keys_of(&plan);
    assert!(sequenced);
    assert_eq!(keys.get(&coll("docs")), Some(&LockMode::Intent));
    for (id, surrogate) in [("a", 1), ("b", 2)] {
        assert_eq!(
            keys.get(&surrogate_key("docs", surrogate)),
            Some(&LockMode::Exclusive)
        );
        assert_eq!(
            keys.get(&kv_key("docs", id.as_bytes())),
            Some(&LockMode::Exclusive)
        );
    }
}

/// Every collection-wide shape locks its collection `Exclusive` and
/// routes to the scheduler when contended.
#[test]
fn a_collection_wide_write_locks_its_collection_exclusive() {
    let plans = [
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: qualified("docs"),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
        PhysicalPlan::Columnar(ColumnarOp::Delete {
            collection: qualified("docs"),
            filters: Vec::new(),
            system_from: None,
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            system_time: nodedb_types::SystemTimeScope::Current,
            returning: None,
            rls_filters: Vec::new(),
            limit: None,
        }),
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
            collection: qualified("docs"),
            restart_identity: false,
        }),
        PhysicalPlan::Kv(KvOp::Truncate {
            collection: qualified("docs"),
            restart_identity: false,
        }),
        PhysicalPlan::Crdt(CrdtOp::ImportSnapshot {
            tenant_id: 1,
            collection: qualified("docs"),
            bytes: Vec::new(),
        }),
    ];
    for plan in plans {
        let (keys, sequenced) = keys_of(&plan);
        assert!(sequenced, "{plan:?}");
        assert_eq!(
            keys.get(&coll("docs")),
            Some(&LockMode::Exclusive),
            "{plan:?}"
        );
    }
}

/// A held TRUNCATE locks its collection `Exclusive`. A fast-path point
/// write announces itself `Intent` on that collection, so it cannot take
/// its keys while the TRUNCATE holds.
#[test]
fn a_held_truncate_fences_a_point_write() {
    let mut table = LockManager::new();
    let truncate = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: qualified("docs"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    let (truncate_keys, _) = keys_of(&truncate);
    assert!(table.try_acquire(TxnId::new(1, 0), truncate_keys));
    let (point_keys, _) = keys_of(&doc_insert("x", 17));
    assert!(
        !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), point_keys),
        "the point write must wait for the truncate"
    );
}

/// A resolved write no Calvin transaction sequences still locks the rows
/// it names, and waits rather than routes when contended.
#[test]
fn a_resolved_write_locks_the_rows_it_names() {
    let doc = PhysicalPlan::Document(DocumentOp::ResolvedWrite {
        mutations: vec![DocumentResolvedMutation::Delete {
            collection: qualified("docs"),
            document_id: "x".to_owned(),
            surrogate: Surrogate::new(17),
            pk_bytes: b"x".to_vec(),
            precondition: None,
            precondition_valid_time: None,
            resolved_sum_targets: Vec::new(),
        }],
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    let (keys, sequenced) = keys_of(&doc);
    assert!(!sequenced);
    assert_eq!(
        keys.get(&surrogate_key("docs", 17)),
        Some(&LockMode::Exclusive)
    );
    assert_eq!(keys.get(&coll("docs")), Some(&LockMode::Intent));

    let kv = PhysicalPlan::Kv(KvOp::ResolvedWrite {
        mutations: vec![KvResolvedMutation::Put {
            collection: qualified("kv"),
            key: b"k".to_vec(),
            value: Vec::new(),
            ttl_ms: 0,
            expire_at_ms: 0,
            surrogate: Surrogate::new(5),
            precondition: None,
            expected_expire_at_ms: None,
        }],
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    let (keys, sequenced) = keys_of(&kv);
    assert!(!sequenced);
    assert_eq!(keys.get(&kv_key("kv", b"k")), Some(&LockMode::Exclusive));
    assert_eq!(keys.get(&coll("kv")), Some(&LockMode::Intent));
}

/// A sync delta never routes to the scheduler, whose resolve refuses it.
/// It locks its document's id key, which a Calvin CRDT write of the same
/// document holds, so a contended delta waits for that write's install.
#[test]
fn a_sync_delta_waits_for_a_calvin_write_of_its_row() {
    let upsert = PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: qualified("docs"),
        document_id: "t1".into(),
        fields: Vec::new(),
        surrogate: Surrogate::new(7),
        partial: true,
        verb: nodedb_physical::physical_plan::CrdtWriteVerb::Insert,
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let delta = PhysicalPlan::Crdt(CrdtOp::Apply {
        collection: qualified("docs"),
        document_id: "t1".into(),
        delta: Vec::new(),
        peer_id: 1,
        mutation_id: 1,
        surrogate: Surrogate::new(7),
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    });
    let (held, upsert_sequenced) = keys_of(&upsert);
    let (requested, delta_sequenced) = keys_of(&delta);
    assert!(upsert_sequenced);
    assert!(!delta_sequenced, "a sync delta must wait, never route");
    let row = kv_key("docs", b"t1");
    assert_eq!(held.get(&row), Some(&LockMode::Exclusive));
    assert_eq!(requested.get(&row), Some(&LockMode::Exclusive));
    assert_ne!(
        requested.get(&coll("docs")),
        Some(&LockMode::Exclusive),
        "a sync delta must not lock its whole collection"
    );

    let mut table = LockManager::new();
    assert!(table.try_acquire(TxnId::new(1, 0), held));
    assert!(
        !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), requested),
        "the delta must not merge into the row while the upsert holds it"
    );
}

/// A transaction batch takes the keys of every write it carries.
#[test]
fn a_transaction_batch_takes_the_keys_of_its_writes() {
    let batch = PhysicalPlan::Meta(MetaOp::TransactionBatch {
        plans: vec![doc_insert("x", 17), doc_insert("y", 18)],
        txn_id: None,
    });
    let (keys, sequenced) = keys_of(&batch);
    assert!(!sequenced);
    assert_eq!(
        keys.get(&surrogate_key("docs", 17)),
        Some(&LockMode::Exclusive)
    );
    assert_eq!(
        keys.get(&surrogate_key("docs", 18)),
        Some(&LockMode::Exclusive)
    );
    assert_eq!(keys.get(&coll("docs")), Some(&LockMode::Intent));
}

fn ts_ingest() -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: qualified("metrics"),
        payload: b"metrics value=1.0 1000000000".to_vec(),
        format: "ilp".to_owned(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn columnar_insert(intent: ColumnarInsertIntent) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: qualified("events"),
        payload: Vec::new(),
        format: "msgpack".to_owned(),
        intent,
        on_conflict_updates: Vec::new(),
        surrogates: vec![Surrogate::new(4), Surrogate::new(5)],
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

/// A timeseries ingest locks its collection `Intent` and nothing else.
/// It waits rather than routes when contended.
#[test]
fn a_timeseries_ingest_announces_its_collection_and_never_routes() {
    let (keys, sequenced) = keys_of(&ts_ingest());
    assert!(!sequenced);
    assert_eq!(keys.get(&coll("metrics")), Some(&LockMode::Intent));
    assert_eq!(keys.len(), 1);
}

/// A columnar insert of every intent locks its rows `Exclusive` and its
/// collection `Intent`. It waits rather than routes when contended.
#[test]
fn a_columnar_insert_locks_its_rows_and_never_routes() {
    for intent in [
        ColumnarInsertIntent::Insert,
        ColumnarInsertIntent::InsertIfAbsent,
        ColumnarInsertIntent::Put,
        ColumnarInsertIntent::InsertUnique,
    ] {
        let (keys, sequenced) = keys_of(&columnar_insert(intent));
        assert!(!sequenced, "{intent:?}");
        assert_eq!(
            keys.get(&coll("events")),
            Some(&LockMode::Intent),
            "{intent:?}"
        );
        for surrogate in [4, 5] {
            assert_eq!(
                keys.get(&surrogate_key("events", surrogate)),
                Some(&LockMode::Exclusive),
                "{intent:?}"
            );
        }
        assert_eq!(keys.len(), 3, "{intent:?}");
    }
}

/// Two concurrent ingests of one collection hold their keys together. A
/// truncate of the collection cannot take it while either holds.
#[test]
fn concurrent_ingests_admit_together_and_fence_a_truncate() {
    let mut table = LockManager::new();
    let (first, _) = keys_of(&ts_ingest());
    let (second, _) = keys_of(&ts_ingest());
    assert!(table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), first));
    assert!(table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 1), second));
    let truncate = PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: qualified("metrics"),
        restart_identity: false,
    });
    let (truncate_keys, _) = keys_of(&truncate);
    assert_eq!(
        truncate_keys.get(&coll("metrics")),
        Some(&LockMode::Exclusive)
    );
    assert!(!table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 2), truncate_keys));
}

/// A fast-path point UPDATE of a balance target row and the Calvin
/// transaction that moves the row's balance lock the same row key
/// `Exclusive`. While the transaction holds its locks, from the grant
/// that stages the balance's post-image to the install, the UPDATE
/// cannot take the key. So it lands before the stage or after the
/// install, and the install never overwrites it.
#[test]
fn a_point_update_of_a_balance_target_is_fenced_by_the_balance_write() {
    let balance = PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: qualified("accts"),
        document_id: "00000009".to_owned(),
        surrogate: Surrogate::new(9),
        column: "balance".to_owned(),
        delta: "5".to_owned(),
        join_column: "account_id".to_owned(),
        join_value: "acc".to_owned(),
        declared_primary_key: None,
    });
    let update = PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: qualified("accts"),
        document_id: "acc".to_owned(),
        surrogate: Some(Surrogate::new(9)),
        pk_bytes: b"acc".to_vec(),
        updates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    });

    // The scheduler expands a transaction's write keys by the same rule.
    let mut calvin_keys = WriteKeys::default();
    add_plan_write_keys(&mut calvin_keys, &balance).expect("a balance write has keys");
    let held = expand_write_key_sets(&calvin_keys.into_key_sets());
    let (requested, sequenced) = keys_of(&update);
    assert!(sequenced);
    assert_eq!(
        held.get(&surrogate_key("accts", 9)),
        Some(&LockMode::Exclusive)
    );
    assert_eq!(
        requested.get(&surrogate_key("accts", 9)),
        Some(&LockMode::Exclusive)
    );

    let mut table = LockManager::new();
    assert!(table.try_acquire(TxnId::new(1, 0), held));
    assert!(
        !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), requested),
        "the UPDATE must not take the row while the balance write holds it"
    );
}

/// A Calvin ingest and a Calvin writer of a chained collection hold the
/// collection `Exclusive`. A gated append and a gated point insert
/// announce the collection `Intent`, so neither lands while the Calvin
/// writer holds its keys.
#[test]
fn a_calvin_ingest_or_chain_write_fences_gated_writes() {
    let mut calvin_ingest = WriteKeys::default();
    add_plan_write_keys(&mut calvin_ingest, &ts_ingest()).expect("an ingest has keys");
    let mut chain = WriteKeys::default();
    chain.whole_collection(qualified("docs").as_str());
    let cases = [
        (calvin_ingest, ts_ingest(), "metrics"),
        (chain, doc_insert("x", 17), "docs"),
    ];
    for (calvin, gated, collection) in cases {
        let held = expand_write_key_sets(&calvin.into_key_sets());
        assert_eq!(held.get(&coll(collection)), Some(&LockMode::Exclusive));
        let (requested, _) = keys_of(&gated);
        assert_eq!(requested.get(&coll(collection)), Some(&LockMode::Intent));

        let mut table = LockManager::new();
        assert!(table.try_acquire(TxnId::new(1, 0), held));
        assert!(
            !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), requested),
            "the gated write to '{collection}' must wait for the Calvin writer"
        );
    }
}

/// A committed redo locks every collection it writes `Exclusive`.
#[test]
fn a_whole_collection_request_locks_each_collection_exclusive() {
    let request = collection_admission_keys(&[
        qualified("a").as_str().to_owned(),
        qualified("b").as_str().to_owned(),
    ]);
    assert!(!request.sequenced);
    assert_eq!(request.keys.get(&coll("a")), Some(&LockMode::Exclusive));
    assert_eq!(request.keys.get(&coll("b")), Some(&LockMode::Exclusive));
    assert_eq!(request.keys.get(&vshard_key()), Some(&LockMode::Intent));
    assert_eq!(request.keys.len(), 3);
}

/// A Calvin transaction that read vShard 0 whole (one home of a
/// cross-shard graph read) and writes `docs` there votes at its stage
/// and installs later. A session commit's redo of `counter` on the same
/// vShard shares no collection with it. The redo waits while the
/// transaction holds its keys, so it never installs between the vote and
/// the install. Two redos of distinct collections run together: each
/// holds the vShard key `Intent`.
#[test]
fn a_redo_waits_for_a_pending_transaction_that_read_its_vshard_whole() {
    use nodedb_cluster::calvin::types::{
        EngineKeySet, ReadWriteSet, SequencedTxn, SortedVec, TxClass,
    };

    use crate::control::cluster::calvin::scheduler::driver::helpers::{LockSite, expand_rw_set};
    use crate::control::planner::calvin::tx_class::static_builder::build_single_vshard_tx_class;

    let write = nodedb_physical::physical_task::PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: crate::types::VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: doc_insert("o1", 17),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let mut tx: TxClass = build_single_vshard_tx_class(&[write], TenantId::new(1), &[])
        .expect("a valid transaction class");
    tx.read_set = ReadWriteSet::new(vec![EngineKeySet::Edge {
        collection: String::new(),
        edges: SortedVec::new(Vec::new()),
        home_vshards: SortedVec::new(vec![0]),
    }]);
    let calvin_keys = expand_rw_set(
        &SequencedTxn {
            epoch: 1,
            position: 0,
            tx_class: Arc::new(tx),
            epoch_system_ms: 1_700_000_000_000,
            epoch_vshard_txn_count: 1,
            lock_owner: None,
            local_plans: None,
        },
        LockSite::On(0),
    );
    assert_eq!(
        calvin_keys.get(&vshard_key()),
        Some(&LockMode::Shared),
        "a read of a whole vShard holds the vShard key on its home"
    );
    // A redo locks each collection it writes `Exclusive`, so two redos
    // that share a vShard key must write distinct collections.
    let redo = |collection: &str| {
        collection_admission_keys(&[qualified(collection).as_str().to_owned()]).keys
    };

    let mut table = LockManager::new();
    let calvin = TxnId::new(1, 0);
    assert!(table.try_acquire(calvin, calvin_keys.clone()));
    assert!(
        !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 0), redo("counter")),
        "the redo must not install between the transaction's vote and its install"
    );
    let _promoted = table.release(calvin);
    assert!(table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 1), redo("counter")));
    assert!(
        table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 2), redo("ledger")),
        "two redos hold the vShard key together"
    );
    assert!(
        !table.try_acquire(TxnId::new(TxnId::AUTOCOMMIT_EPOCH, 3), redo("counter")),
        "two redos of one collection still exclude each other"
    );
    assert!(
        !table.try_acquire(calvin, calvin_keys),
        "a transaction that reads the vShard whole waits for the admitted redos"
    );
}
