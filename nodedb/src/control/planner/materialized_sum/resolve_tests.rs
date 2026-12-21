use super::*;

use nodedb_physical::physical_task::PostSetOp;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::{MaterializedSumDef, StoredCollection};
use crate::types::VShardId;
use crate::wal::WalManager;

const TENANT: TenantId = TenantId::new(7);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create materialized-sum test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("msum.wal"))
            .expect("open materialized-sum test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct materialized-sum state");
    (state, directory)
}

/// Declare `entries` (the source collection) as the source of a
/// `balance` materialized sum on `accounts`, joined on `account_id`.
fn declare_binding(state: &SharedState) {
    let catalog = state.credentials.catalog();
    let mut target = StoredCollection::stamped_for_test(TENANT.as_u64(), "accounts", "tester");
    target.materialized_sums.push(MaterializedSumDef {
        target_collection: "accounts".to_string(),
        target_column: "balance".to_string(),
        source_collection: "entries".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
    });
    catalog
        .put_collection(DB, &target)
        .expect("persist target collection");
    let source = StoredCollection::stamped_for_test(TENANT.as_u64(), "entries", "tester");
    catalog
        .put_collection(DB, &source)
        .expect("persist source collection");
    state.materialized_sum_index.invalidate();
}

/// Declare a SECOND materialized sum on the same source, reading the SAME
/// join column into a DIFFERENT target collection.
fn declare_second_binding(state: &SharedState) {
    let catalog = state.credentials.catalog();
    let mut target = StoredCollection::stamped_for_test(TENANT.as_u64(), "audit_totals", "tester");
    target.materialized_sums.push(MaterializedSumDef {
        target_collection: "audit_totals".to_string(),
        target_column: "balance".to_string(),
        source_collection: "entries".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
    });
    catalog
        .put_collection(DB, &target)
        .expect("persist second target collection");
    state.materialized_sum_index.invalidate();
}

fn body(account_id: &str) -> Vec<u8> {
    let map = rmpv::Value::Map(vec![
        (
            rmpv::Value::String("account_id".into()),
            rmpv::Value::String(account_id.into()),
        ),
        (
            rmpv::Value::String("amount".into()),
            rmpv::Value::Integer(25.into()),
        ),
    ]);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &map).expect("encode test body");
    buf
}

fn insert_task(collection: &str, value: Vec<u8>) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TENANT,
        vshard_id: VShardId::new(0),
        database_id: DB,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(DB, collection),
            document_id: "e1".to_string(),
            value,
            if_absent: false,
            surrogate: Surrogate::new(900),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn resolved_of(task: &PhysicalTask) -> &[ResolvedSumTarget] {
    match &task.plan {
        PhysicalPlan::Document(DocumentOp::PointInsert {
            resolved_sum_targets,
            ..
        }) => resolved_sum_targets,
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A join key that names an existing target row resolves to THAT row's
/// surrogate — the value the Data Plane needs to address the balance.
#[tokio::test]
async fn resolving_join_key_populates_the_target_surrogate() {
    let (state, _directory) = test_state();
    declare_binding(&state);
    let target_surrogate = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"acc-1",
        )
        .await
        .expect("bind target row");

    let mut tasks = vec![insert_task("entries", body("acc-1"))];
    resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
        .await
        .expect("resolution succeeds");

    assert_eq!(
        resolved_of(&tasks[0]),
        &[ResolvedSumTarget::new(
            "accounts",
            "acc-1",
            target_surrogate
        )]
    );
}

/// Two bindings of one source that share a join column resolve to TWO
/// entries, one per target collection — not one entry the second binding
/// silently inherits.
///
/// Deduped on the join value alone, the second lookup never happens and the
/// plan carries only `accounts`' row. The Data-Plane fold then writes
/// `audit_totals`' balance into a row of that surrogate, and both stored
/// totals are wrong with nothing reported.
#[tokio::test]
async fn two_bindings_sharing_a_join_column_resolve_separately() {
    let (state, _directory) = test_state();
    declare_binding(&state);
    declare_second_binding(&state);
    let accounts_row = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"acc-1",
        )
        .await
        .expect("bind accounts row");
    let audit_row = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "audit_totals"),
            TENANT,
            b"acc-1",
        )
        .await
        .expect("bind audit_totals row");
    assert_ne!(
        accounts_row, audit_row,
        "the two targets must be different rows, or the test cannot fail"
    );

    let mut tasks = vec![insert_task("entries", body("acc-1"))];
    resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
        .await
        .expect("resolution succeeds");

    let resolved = resolved_of(&tasks[0]);
    assert_eq!(
        resolved.len(),
        2,
        "one entry per binding, not one per join value: {resolved:?}"
    );
    assert_eq!(
        nodedb_physical::physical_plan::resolved_sum_surrogate(resolved, "accounts", "acc-1"),
        Some(accounts_row)
    );
    assert_eq!(
        nodedb_physical::physical_plan::resolved_sum_surrogate(resolved, "audit_totals", "acc-1"),
        Some(audit_row)
    );
}

/// A join key naming no target row fails the statement with a typed error
/// that says which collection, column, and value cannot be resolved.
/// Skipping the row will leave the stored balance short of the sum
/// `VERIFY_BALANCE` recomputes over every source row.
#[tokio::test]
async fn unresolvable_join_key_fails_with_a_typed_error() {
    let (state, _directory) = test_state();
    declare_binding(&state);

    let mut tasks = vec![insert_task("entries", body("acc-missing"))];
    let error =
        resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
            .await
            .expect_err("a missing target must fail the statement");

    match error {
        crate::Error::MaterializedSumTargetNotFound {
            target_collection,
            join_column,
            join_value,
        } => {
            assert_eq!(target_collection, "accounts");
            assert_eq!(join_column, "account_id");
            assert_eq!(join_value, "acc-missing");
        }
        other => panic!("expected MaterializedSumTargetNotFound, got {other:?}"),
    }
}

/// A collection that drives no binding — nearly every collection — leaves
/// the slot empty and never reaches the resolution path at all.
#[tokio::test]
async fn collection_without_bindings_resolves_nothing() {
    let (state, _directory) = test_state();
    declare_binding(&state);

    let mut tasks = vec![insert_task("unrelated", body("acc-1"))];
    resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
        .await
        .expect("resolution succeeds");

    assert!(resolved_of(&tasks[0]).is_empty());
    // The gate that produced that empty slot: the index reports no bindings
    // for this source, so no join value is extracted and no surrogate
    // lookup is issued.
    assert!(
        state
            .materialized_sum_index
            .bindings_for_source(
                state.credentials.catalog(),
                state.schema_version.current(),
                DB,
                TENANT,
                "unrelated",
            )
            .expect("index probe")
            .is_none()
    );
}

/// A batch resolves each DISTINCT join value once, so a page of rows
/// against one account yields one entry rather than one per row.
#[tokio::test]
async fn repeated_join_values_resolve_once() {
    let (state, _directory) = test_state();
    declare_binding(&state);
    let target_surrogate = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"acc-1",
        )
        .await
        .expect("bind target row");

    let mut tasks = vec![PhysicalTask {
        tenant_id: TENANT,
        vshard_id: VShardId::new(0),
        database_id: DB,
        plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: nodedb_types::QualifiedCollection::new(DB, "entries"),
            documents: vec![
                ("e1".to_string(), body("acc-1")),
                ("e2".to_string(), body("acc-1")),
            ],
            if_absent: false,
            surrogates: vec![Surrogate::new(901), Surrogate::new(902)],
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![Default::default(); 2],
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }];
    resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
        .await
        .expect("resolution succeeds");

    match &tasks[0].plan {
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            resolved_sum_targets,
            ..
        }) => assert_eq!(
            resolved_sum_targets,
            &[ResolvedSumTarget::new(
                "accounts",
                "acc-1",
                target_surrogate
            )]
        ),
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// The fixture pair this module's cross-shard tests rest on.
#[test]
fn the_fixture_target_is_cross_shard() {
    assert_ne!(
        nodedb_types::CollectionKey::from_bare(DB, "entries").vshard(),
        nodedb_types::CollectionKey::from_bare(DB, "accounts").vshard(),
        "'accounts' must not share 'entries'' vShard"
    );
}

/// A staged `INSERT ... SELECT` emits one `PointInsert` per copied row,
/// in the open transaction. The pass the expander runs on them ships each
/// cross-shard balance on a task homed on the target, in that same
/// transaction. The redo's fold table then names no cross-shard target,
/// so the install never folds one on the source's core.
#[tokio::test]
async fn expanded_inserts_ship_cross_shard_balances_and_fold_none() {
    let (state, _directory) = test_state();
    declare_binding(&state);
    state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"acc-1",
        )
        .await
        .expect("bind target row");
    let txn = Some(crate::types::TxnId::new(41));
    let mut tasks: Vec<PhysicalTask> = (0..2)
        .map(|_| {
            let mut task = insert_task("entries", body("acc-1"));
            task.txn_id = txn;
            task
        })
        .collect();

    let reads = crate::control::server::shared::plan_admission::append_sum_and_period_targets(
        &state,
        &mut tasks,
        TENANT,
        DB,
        txn,
        TraceId::ZERO,
    )
    .await
    .expect("the pass succeeds");
    assert!(reads.is_empty(), "an insert reads no image");

    let balances: Vec<&PhysicalTask> = tasks
        .iter()
        .filter(|task| {
            matches!(
                task.plan,
                PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { .. })
            )
        })
        .collect();
    assert_eq!(balances.len(), 2, "one balance per copied row");
    for balance in balances {
        assert_eq!(
            balance.vshard_id,
            crate::query::sum_target_vshard(DB, "accounts")
        );
        assert_eq!(balance.txn_id, txn, "the balance joins the transaction");
        match &balance.plan {
            PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { delta, .. }) => {
                assert_eq!(delta, "25");
            }
            other => panic!("plan shape changed: {other:?}"),
        }
    }

    let plans: Vec<PhysicalPlan> = tasks.iter().map(|task| task.plan.clone()).collect();
    assert!(
        crate::control::wal_replication::transaction_redo::sum_targets::redo_sum_targets(&plans)
            .is_empty(),
        "the source core folds no cross-shard target"
    );
}

/// A source that drives a cross-shard target is reported. A collection
/// that drives nothing is not.
#[test]
fn a_cross_shard_source_is_reported() {
    let (state, _directory) = test_state();
    declare_binding(&state);

    assert!(drives_cross_shard_sum(&state, "entries", TENANT, DB).expect("index probe"));
    assert!(!drives_cross_shard_sum(&state, "unrelated", TENANT, DB).expect("index probe"));
}

/// A source whose every target shares its vShard rides the source write,
/// so it reports no cross-shard sum.
#[test]
fn a_co_resident_source_is_not_cross_shard() {
    let (state, _directory) = test_state();
    let (source, target) = ("uo_entries", "uo_accounts");
    assert_eq!(
        nodedb_types::CollectionKey::from_bare(DB, source).vshard(),
        nodedb_types::CollectionKey::from_bare(DB, target).vshard(),
        "the pair must share a vShard"
    );
    let catalog = state.credentials.catalog();
    let mut stored = StoredCollection::stamped_for_test(TENANT.as_u64(), target, "tester");
    stored.materialized_sums.push(MaterializedSumDef {
        target_collection: target.to_string(),
        target_column: "balance".to_string(),
        source_collection: source.to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
    });
    catalog
        .put_collection(DB, &stored)
        .expect("persist target collection");
    catalog
        .put_collection(
            DB,
            &StoredCollection::stamped_for_test(TENANT.as_u64(), source, "tester"),
        )
        .expect("persist source collection");
    state.materialized_sum_index.invalidate();

    assert!(!drives_cross_shard_sum(&state, source, TENANT, DB).expect("index probe"));
}

#[tokio::test]
async fn integer_and_bool_join_keys_resolve_target_surrogates() {
    let (state, _directory) = test_state();
    declare_binding(&state);
    let int_surrogate = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"42",
        )
        .await
        .expect("bind int target");
    let bool_surrogate = state
        .surrogate_assigner
        .assign(
            nodedb_types::CollectionKey::from_bare(DB, "accounts"),
            TENANT,
            b"true",
        )
        .await
        .expect("bind bool target");

    let encode_body = |key: rmpv::Value| -> Vec<u8> {
        let map = rmpv::Value::Map(vec![
            (rmpv::Value::String("account_id".into()), key),
            (
                rmpv::Value::String("amount".into()),
                rmpv::Value::Integer(15.into()),
            ),
        ]);
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &map).expect("encode body");
        buf
    };

    let mut tasks = vec![
        insert_task("entries", encode_body(rmpv::Value::Integer(42.into()))),
        insert_task("entries", encode_body(rmpv::Value::Boolean(true))),
    ];
    resolve_materialized_sum_targets(&state, &mut tasks, TENANT, DB, None, TraceId::ZERO)
        .await
        .expect("resolution succeeds");

    assert_eq!(
        resolved_of(&tasks[0]),
        &[ResolvedSumTarget::new("accounts", "42", int_surrogate)]
    );
    assert_eq!(
        resolved_of(&tasks[1]),
        &[ResolvedSumTarget::new("accounts", "true", bool_surrogate)]
    );
}
