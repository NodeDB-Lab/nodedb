// SPDX-License-Identifier: BUSL-1.1

use std::sync::RwLock;

use nodedb_cluster::RoutingTable;
use nodedb_physical::physical_plan::{DocumentPageSource, GraphOp, MetaOp};
use nodedb_types::{
    CloneOrigin, DatabaseId, Lsn, QualifiedCollection, ReturningColumns, ReturningSpec, TenantId,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::lease::QueryLeaseScope;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::catalog::trigger_types::{TriggerEvents, TriggerSecurity};
use crate::control::security::catalog::{MaterializedSumDef, PeriodLockDef, StoredCollection};
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadSetEntry};
use crate::control::server::shared::session::{SessionId, SessionStore};
use crate::control::state::SharedState;
use crate::types::VShardId;
use crate::wal::WalManager;
use nodedb_query::SqlExpr;

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_stage_paged_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn make_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("stage-paged.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let dst = StoredCollection::stamped_for_test(1, "dst", "owner");
    let src = StoredCollection::stamped_for_test(1, "src", "owner");
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &dst)
        .expect("put dst");
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &src)
        .expect("put src");
    state
}

fn insert_select_task(target: &str) -> PhysicalTask {
    let vshard_id = CollectionKey::from_qualified_str(DatabaseId::DEFAULT, target)
        .expect("key")
        .vshard();
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id,
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, target),
            source: RowSource::DocumentPages(DocumentPageSource {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                offset: 0,
                limit: None,
                column_map: Vec::new(),
            }),
            returning: None,
            rls_filters: Vec::new(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn make_ctx<'a>(
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    auth: &'a AuthContext,
    txn: &'a DmlTxnCtx<'a>,
    lease_scope: &'a Arc<QueryLeaseScope>,
    fire_triggers: bool,
    single_statement_implicit: bool,
) -> TxnTaskContext<'a> {
    TxnTaskContext {
        state,
        identity,
        auth,
        txn,
        lease_scope,
        fire_triggers,
        single_statement_implicit,
        cascade_depth: 0,
    }
}

fn trigger(
    name: &str,
    timing: TriggerTiming,
    execution_mode: TriggerExecutionMode,
    granularity: TriggerGranularity,
) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
        collection: "dst".into(),
        timing,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity,
        when_condition: None,
        body_sql: "SELECT 1".into(),
        priority: 0,
        enabled: true,
        execution_mode,
        security: TriggerSecurity::Definer,
        batch_mode: Default::default(),
        owner: "owner".into(),
        created_at: 0,
        descriptor_version: 1,
        modification_hlc: Default::default(),
    }
}

#[test]
fn eligibility_checks_implicit_triggers_clones_and_sums() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = make_state(&dir);
    let id = identity();
    let auth = AuthContext::from_identity(&id, "test-session".into());
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5410".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let task = insert_select_task("dst");

    assert!(
        can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("eligible")
    );
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, false),
            &task,
        )
        .expect("not single_statement_implicit")
    );

    state.trigger_registry.register(trigger(
        "after_stmt",
        TriggerTiming::After,
        TriggerExecutionMode::Sync,
        TriggerGranularity::Statement,
    ));
    assert!(
        can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("statement trigger allows dp stage")
    );
    state.trigger_registry.register(trigger(
        "before_row",
        TriggerTiming::Before,
        TriggerExecutionMode::Sync,
        TriggerGranularity::Row,
    ));
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("row trigger blocks dp stage")
    );
    assert!(
        can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, false, true),
            &task,
        )
        .expect("fire_triggers=false allows dp stage")
    );
    state
        .trigger_registry
        .unregister(DatabaseId::DEFAULT, 1, "before_row");

    let mut coll = state
        .credentials
        .catalog()
        .get_collection(DatabaseId::DEFAULT, 1, "dst")
        .expect("get")
        .expect("dst");
    coll.cloned_from = Some(CloneOrigin {
        source_database: DatabaseId::DEFAULT,
        source_collection: "other".into(),
        as_of_lsn: Lsn::new(1),
        clone_created_at: Lsn::new(1),
        kv_surrogate_ceiling: None,
    });
    coll.clone_status = CloneStatus::Shadowed;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put clone");
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("shadowed clone blocked")
    );
    coll.cloned_from = None;
    coll.clone_status = CloneStatus::Materialized;

    coll.period_lock = Some(PeriodLockDef {
        period_column: "p".into(),
        ref_table: "periods".into(),
        ref_pk: "id".into(),
        status_column: "status".into(),
        allowed_statuses: vec!["OPEN".into()],
    });
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put lock");
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("period lock blocked")
    );
    coll.period_lock = None;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("clear lock");

    let mut target_coll = StoredCollection::stamped_for_test(1, "totals", "owner");
    target_coll.materialized_sums.push(MaterializedSumDef {
        target_collection: "totals".into(),
        target_column: "total".into(),
        source_collection: "dst".into(),
        join_column: "tid".into(),
        value_expr: SqlExpr::Column("n".into()),
    });
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &target_coll)
        .expect("put sum target");
    state.schema_version.bump();
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("materialized sum source blocked")
    );
}

#[test]
fn eligibility_checks_session_isolation_and_local_leader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = make_state(&dir);
    let id = identity();
    let auth = AuthContext::from_identity(&id, "test-session".into());
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5412".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let task = insert_select_task("dst");
    let target_vshard = task.vshard_id;
    let foreign_vshard = VShardId::new(target_vshard.as_u32() ^ 1);

    sessions.record_read_entries(
        addr,
        vec![ReadSetEntry {
            engine: EngineTag::Document,
            database_id: DatabaseId::DEFAULT,
            tenant_id: TenantId::new(1),
            collection: "foreign".into(),
            key: ReadKey::Predicate,
            observed_at: None,
            home: Some(foreign_vshard),
        }],
    );
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("foreign read blocked")
    );
    let _ = sessions.take_read_set(addr);

    assert!(sessions.buffer_write(
        addr,
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: foreign_vshard,
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Meta(MetaOp::WalAppend {
                payload: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        },
    ));
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("foreign buffered write blocked")
    );
    sessions.rollback(addr).expect("rollback");
    sessions.begin(addr).expect("re-begin");

    assert!(sessions.buffer_write(
        addr,
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: target_vshard,
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges: Vec::new() }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        },
    ));
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("sequenced graph write blocked")
    );
    sessions.rollback(addr).expect("rollback");
    sessions.begin(addr).expect("re-begin");

    assert!(sessions.record_dp_staged(
        addr,
        DpStagedMarker {
            vshard_id: foreign_vshard,
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "foreign"),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: true,
            lease_scope: None,
        },
    ));
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("foreign dp marker blocked")
    );
    sessions.rollback(addr).expect("rollback");
    sessions.begin(addr).expect("re-begin");

    let routing = Arc::new(RwLock::new(RoutingTable::uniform(2, &[9, 10], 2)));
    Arc::get_mut(&mut state).expect("sole").cluster_routing = Some(routing);
    assert!(
        !can_stage_insert_select_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &task,
        )
        .expect("non-local leader blocked")
    );
}

#[tokio::test]
async fn paged_driver_errors_before_marker_and_handles_empty_sources() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = make_state(&dir);
    let id = identity();
    let auth = AuthContext::from_identity(&id, "test-session".into());
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5411".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let ctx = make_ctx(&state, &id, &auth, &txn, &lease, true, true);
    let missing = insert_select_task("missing_target");

    let res = stage_insert_select_paged(&ctx, missing, |_task| async {
        Err(crate::Error::Internal {
            detail: "unexpected dispatch".into(),
        })
    })
    .await;
    assert!(matches!(
        res,
        Err(StagingGateError::Dispatch(
            crate::Error::CollectionNotFound { .. }
        ))
    ));
    assert!(sessions.dp_staged_markers(addr).is_empty());

    let empty_returning = PhysicalTask {
        plan: PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
            source: RowSource::DocumentPages(DocumentPageSource {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: nodedb_types::SystemTimeScope::Current,
                offset: 0,
                limit: Some(0),
                column_map: Vec::new(),
            }),
            returning: Some(ReturningSpec {
                columns: ReturningColumns::Star,
                precommit: None,
            }),
            rls_filters: Vec::new(),
        }),
        ..insert_select_task("dst")
    };
    let outcome = stage_insert_select_paged(&ctx, empty_returning, |_task| async {
        Err(crate::Error::Internal {
            detail: "empty source dispatches nothing".into(),
        })
    })
    .await;
    let outcome = match outcome {
        Ok(o) => o,
        Err(StagingGateError::Dispatch(e)) => panic!("unexpected error: {e}"),
        Err(StagingGateError::Rejected { code }) => panic!("unexpected rejection: {code:?}"),
    };
    assert_eq!(outcome.affected, 0);
    assert_eq!(outcome.returning_rows, vec![Vec::<u8>::new()]);
    assert!(sessions.dp_staged_markers(addr).is_empty());
}
