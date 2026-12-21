use super::*;
use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadPoint};
use crate::types::{DatabaseId, KeyRepr, VShardId};
use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::Surrogate;

/// Find two collection names whose default-database vShards differ, so the
/// built `TxClass` spans ≥2 vShards (required by `TxClass::new`).
pub(super) fn two_distinct_collections() -> (String, String) {
    let mut first: Option<(String, u32)> = None;
    for i in 0u32..1024 {
        let name = format!("coll_{i}");
        let v = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, &name)
            .vshard()
            .as_u32();
        match &first {
            Some((fname, fv)) if *fv != v => return (fname.clone(), name),
            Some(_) => {}
            None => first = Some((name, v)),
        }
    }
    panic!("could not find two distinct-vShard collections in 1024 tries");
}

pub(super) fn point_insert_task(collection: &str, surrogate: u32) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            document_id: "d1".to_owned(),
            surrogate: Surrogate::new(surrogate),
            value: vec![],
            if_absent: false,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

fn read_entry(collection: &str, key: ReadKey) -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Document,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: collection.to_owned(),
        key,
        observed_at: None,
        home: None,
    }
}

#[test]
fn single_vshard_builder_preserves_database_scope() {
    // A plan in a non-default database names its collection qualified.
    let mut task = point_insert_task("7/db_scoped", 1);
    task.database_id = DatabaseId::new(7);
    let tx = build_single_vshard_tx_class(&[task], TenantId::new(1), &[])
        .expect("valid single-vshard TxClass");
    assert_eq!(tx.database_id, DatabaseId::new(7));
}

#[test]
fn builder_rejects_cross_database_batches() {
    let (col_a, col_b) = two_distinct_collections();
    let first = point_insert_task(&col_a, 1);
    let mut second = point_insert_task(&col_b, 2);
    second.database_id = DatabaseId::new(7);
    let error = build_static_tx_class(&[first, second], TenantId::new(1), &[])
        .expect_err("cross-database Calvin batch must fail");
    assert!(error.to_string().contains("multiple databases"));
}

#[test]
fn builder_rejects_cross_tenant_task_batches() {
    let (col_a, col_b) = two_distinct_collections();
    let first = point_insert_task(&col_a, 1);
    let mut second = point_insert_task(&col_b, 2);
    second.tenant_id = TenantId::new(2);
    let error = build_static_tx_class(&[first, second], TenantId::new(1), &[])
        .expect_err("cross-tenant Calvin task batch must fail");
    assert!(error.to_string().contains("multiple tenants"));
}

#[test]
fn builder_rejects_cross_tenant_read_entries() {
    let (col_a, col_b) = two_distinct_collections();
    let tasks = vec![point_insert_task(&col_a, 1), point_insert_task(&col_b, 2)];
    let mut foreign_read = read_entry(
        "read_col",
        ReadKey::Point {
            repr: ReadPoint::Surrogate(42),
        },
    );
    foreign_read.tenant_id = TenantId::new(2);
    let error = build_static_tx_class(&tasks, TenantId::new(1), &[foreign_read])
        .expect_err("cross-tenant Calvin read entry must fail");
    assert!(error.to_string().contains("multiple tenants"));
}

#[test]
fn build_static_populates_read_set_and_unions_read_participants() {
    let (col_a, col_b) = two_distinct_collections();
    let tasks = vec![point_insert_task(&col_a, 1), point_insert_task(&col_b, 2)];

    // Synthetic read-set: one point read (surrogate identity) and one
    // collection-scoped predicate read, on two collections distinct from
    // the write collections.
    let reads = vec![
        read_entry(
            "read_col",
            ReadKey::Point {
                repr: ReadPoint::Surrogate(42),
            },
        ),
        read_entry("scan_col", ReadKey::Predicate),
    ];

    let tx = build_static_tx_class(&tasks, TenantId::new(1), &reads)
        .expect("valid multi-vShard TxClass");

    // versioned_reads (the validation set) carries the same session reads,
    // 1:1.
    assert_eq!(
        tx.versioned_reads.len(),
        reads.len(),
        "versioned_reads must carry one entry per session read"
    );
    for (entry, read) in tx.versioned_reads.iter().zip(reads.iter()) {
        assert_eq!(entry.collection, read.collection);
        let expected_key = match &read.key {
            ReadKey::Point { repr } => {
                nodedb_cluster::calvin::types::ReadKeyIdent::Point(repr.to_key_repr())
            }
            ReadKey::Predicate => nodedb_cluster::calvin::types::ReadKeyIdent::Predicate,
            ReadKey::IndexEq { field, value } => {
                nodedb_cluster::calvin::types::ReadKeyIdent::IndexEq {
                    field: field.clone(),
                    value: value.clone(),
                }
            }
            ReadKey::IndexRange { field, lo, hi } => {
                nodedb_cluster::calvin::types::ReadKeyIdent::IndexRange {
                    field: field.clone(),
                    lo: lo.clone(),
                    hi: hi.clone(),
                }
            }
        };
        assert_eq!(entry.key, expected_key);
    }

    // read_set is collection-homed from the session reads: both read
    // collections appear (Document engine → Document keyset).
    let read_colls: std::collections::BTreeSet<&str> =
        tx.read_set.0.iter().map(|ks| ks.collection()).collect();
    assert!(
        read_colls.contains("read_col"),
        "read_col must be in read_set"
    );
    assert!(
        read_colls.contains("scan_col"),
        "scan_col must be in read_set"
    );

    // participating_vshards is write ∪ read: it contains the two write
    // collections' vShards AND both read collections' vShards.
    let participants: std::collections::BTreeSet<u32> = tx
        .participating_vshards()
        .iter()
        .map(|v| v.as_u32())
        .collect();
    for coll in [col_a.as_str(), col_b.as_str(), "read_col", "scan_col"] {
        let v = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, coll)
            .vshard()
            .as_u32();
        assert!(
            participants.contains(&v),
            "participant set must include the vShard of {coll}"
        );
    }
    // Every write shard is still present (the read union never drops one).
    for v in tx.write_set.participating_vshards().expect("participants") {
        assert!(
            participants.contains(&v.as_u32()),
            "read union must not drop a write shard"
        );
    }
}

/// The lock request the scheduler takes for `tx_class` at `position`.
fn locks(
    tx_class: TxClass,
    position: u32,
) -> std::collections::BTreeMap<
    crate::control::cluster::calvin::scheduler::LockKey,
    crate::control::cluster::calvin::scheduler::LockMode,
> {
    crate::control::cluster::calvin::scheduler::driver::helpers::expand_rw_set(
        &nodedb_cluster::calvin::types::SequencedTxn {
            epoch: 1,
            position,
            tx_class: std::sync::Arc::new(tx_class),
            epoch_system_ms: 1_700_000_000_000,
            epoch_vshard_txn_count: 2,
            lock_owner: None,
            local_plans: None,
        },
        crate::control::cluster::calvin::scheduler::driver::helpers::LockSite::Everywhere,
    )
}

/// A predicate read locks its whole collection `Shared`. A later row
/// writer of that collection takes `Intent` on it, so it waits until the
/// reader releases. A point read locks its row `Shared` and its
/// collection `IntentShared`.
#[test]
fn a_predicate_read_blocks_a_later_writer_until_released() {
    use crate::control::cluster::calvin::scheduler::LockMode;
    use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
    use crate::control::cluster::calvin::scheduler::{AcquireOutcome, LockKey, LockManager};

    let (col_a, col_b) = two_distinct_collections();
    let tasks = vec![point_insert_task(&col_a, 1), point_insert_task(&col_b, 2)];
    let reads = vec![
        read_entry("scan_col", ReadKey::Predicate),
        read_entry(
            "read_col",
            ReadKey::Point {
                repr: ReadPoint::Surrogate(9),
            },
        ),
    ];
    let reader = build_static_tx_class(&tasks, TenantId::new(1), &reads)
        .expect("valid multi-vShard TxClass");
    let reader_locks = locks(reader, 0);
    assert_eq!(
        reader_locks.get(&LockKey::Collection {
            collection: std::sync::Arc::from("scan_col"),
        }),
        Some(&LockMode::Shared)
    );
    assert_eq!(
        reader_locks.get(&LockKey::Surrogate {
            collection: std::sync::Arc::from("read_col"),
            surrogate: 9,
        }),
        Some(&LockMode::Shared)
    );
    assert_eq!(
        reader_locks.get(&LockKey::Collection {
            collection: std::sync::Arc::from("read_col"),
        }),
        Some(&LockMode::IntentShared),
        "a point read announces itself on its collection"
    );

    let writer =
        build_single_vshard_tx_class(&[point_insert_task("scan_col", 5)], TenantId::new(1), &[])
            .expect("writer TxClass");

    let (first, second) = (TxnId::new(1, 0), TxnId::new(1, 1));
    let mut table = LockManager::new();
    assert_eq!(
        table.acquire(first, reader_locks).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        table.acquire(second, locks(writer, 1)).outcome,
        AcquireOutcome::Blocked,
        "a row writer waits for the predicate reader of its collection"
    );
    assert_eq!(table.release(first), vec![second]);
}

#[test]
fn empty_read_set_yields_empty_read_and_versioned_reads() {
    let (col_a, col_b) = two_distinct_collections();
    let tasks = vec![point_insert_task(&col_a, 1), point_insert_task(&col_b, 2)];
    let tx =
        build_static_tx_class(&tasks, TenantId::new(1), &[]).expect("valid multi-vShard TxClass");
    assert!(tx.versioned_reads.is_empty());
    assert!(tx.read_set.is_empty(), "no session reads → empty read_set");
    // Participants collapse to the write-derived set when there are no reads.
    assert_eq!(
        tx.participating_vshards(),
        tx.write_set
            .participating_vshards()
            .expect("participants")
            .as_slice()
    );
}

/// A read of a collection the transaction also writes reaches both the
/// routing read_set and `versioned_reads`. A staged write moves no
/// committed version, so validating the read never aborts the
/// transaction on its own write, and a concurrent writer of the row still
/// aborts it.
#[test]
fn a_read_of_a_written_collection_is_validated() {
    let (col_a, col_b) = two_distinct_collections();
    let tasks = vec![point_insert_task(&col_a, 1), point_insert_task(&col_b, 2)];

    let reads = vec![read_entry(
        &col_a,
        ReadKey::Point {
            repr: ReadPoint::Surrogate(11),
        },
    )];

    let tx = build_static_tx_class(&tasks, TenantId::new(1), &reads)
        .expect("valid multi-vShard TxClass");

    assert_eq!(
        tx.versioned_reads.len(),
        1,
        "a read of a written collection must reach versioned_reads"
    );
    assert_eq!(tx.versioned_reads.0[0].collection, col_a);
    assert_eq!(
        tx.versioned_reads.0[0].key,
        nodedb_cluster::calvin::types::ReadKeyIdent::Point(KeyRepr::Surrogate(11))
    );

    let read_colls: std::collections::BTreeSet<&str> =
        tx.read_set.0.iter().map(|ks| ks.collection()).collect();
    assert!(
        read_colls.contains(col_a.as_str()),
        "a read of a written collection must also reach the routing read_set"
    );
}

#[test]
fn single_point_write_strict_rejects_but_single_vshard_builder_accepts() {
    // One point-write task → one collection → one vshard. This is exactly the
    // shape the contended point-write routing path builds.
    let tasks = vec![point_insert_task("users", 7)];
    let want_vshard = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users")
        .vshard()
        .as_u32();

    // Strict builder rejects the single-vshard write set.
    let strict = build_static_tx_class(&tasks, TenantId::new(1), &[]);
    assert!(
        matches!(strict, Err(crate::Error::BadRequest { .. })),
        "strict builder must reject single-vshard write set"
    );

    // Single-vshard builder accepts it, with exactly one participating vshard.
    let tx = build_single_vshard_tx_class(&tasks, TenantId::new(1), &[])
        .expect("single-vshard TxClass accepted");
    assert_eq!(tx.participating_vshards().len(), 1);
    assert_eq!(tx.participating_vshards()[0].as_u32(), want_vshard);
}
