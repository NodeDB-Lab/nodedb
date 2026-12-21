use super::*;
use crate::types::{DatabaseId, VShardId};
use nodedb_physical::physical_plan::DocumentOp;

fn bulk_delete_task(collection: &str) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            filters: vec![],
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: vec![],
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn single_collection_predicate_strict_rejects_but_single_vshard_builder_accepts() {
    // One BulkDelete task on ONE collection resolves to exactly one
    // vshard. This is exactly the shape the contended single-shard
    // predicate-write routing path builds.
    let tasks = vec![bulk_delete_task("users")];
    let want_vshard = nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "users")
        .vshard()
        .as_u32();

    // Strict builder rejects the single-vshard write set.
    let strict = build_predicted_tx_class(&tasks, TenantId::new(1), "users", &[7, 8], &[]);
    assert!(
        matches!(strict, Err(crate::Error::BadRequest { .. })),
        "strict predicted builder must reject single-vshard write set"
    );

    // Single-vshard builder accepts it, with exactly one participating vshard.
    let tx =
        build_single_vshard_predicted_tx_class(&tasks, TenantId::new(1), "users", &[7, 8], &[])
            .expect("single-vshard predicted TxClass accepted")
            .expect("non-empty write set builds a TxClass");
    assert_eq!(tx.participating_vshards().len(), 1);
    assert_eq!(tx.participating_vshards()[0].as_u32(), want_vshard);
}

#[test]
fn zero_match_predicate_builds_no_tx_class() {
    // A predicate matching no rows decides an empty write set: nothing to
    // sequence, so the builder reports "no transaction" rather than an
    // error the retry loop will mistake for predicate drift.
    let tasks = vec![bulk_delete_task("users")];
    let built = build_single_vshard_predicted_tx_class(&tasks, TenantId::new(1), "users", &[], &[])
        .expect("zero-match predicate is not an error");
    assert!(built.is_none(), "zero-match predicate builds no TxClass");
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

/// An OLLP predicate write locks its predicted rows and its whole
/// collection. An insert of a row the prediction never saw (a phantom)
/// waits for it, so the predicate cannot miss the row on one replica and
/// match it on another.
#[test]
fn an_ollp_predicate_write_blocks_a_phantom_insert() {
    use crate::control::cluster::calvin::scheduler::lock_manager::TxnId;
    use crate::control::cluster::calvin::scheduler::{AcquireOutcome, LockManager};

    let predicate = build_single_vshard_predicted_tx_class(
        &[bulk_delete_task("users")],
        TenantId::new(1),
        "users",
        &[7],
        &[],
    )
    .expect("predicted TxClass")
    .expect("non-empty write set");
    let insert_task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "users"),
            document_id: "phantom".to_owned(),
            value: Vec::new(),
            if_absent: false,
            surrogate: nodedb_types::Surrogate::new(99),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    };
    let insert = super::super::build_single_vshard_tx_class(&[insert_task], TenantId::new(1), &[])
        .expect("insert TxClass");

    let (first, second) = (TxnId::new(1, 0), TxnId::new(1, 1));
    let mut table = LockManager::new();
    assert_eq!(
        table.acquire(first, locks(predicate, 0)).outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        table.acquire(second, locks(insert, 1)).outcome,
        AcquireOutcome::Blocked,
        "a phantom insert waits for the predicate write"
    );
    assert_eq!(table.release(first), vec![second]);
}
