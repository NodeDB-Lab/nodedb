// SPDX-License-Identifier: BUSL-1.1

use std::sync::{Arc, RwLock};

use nodedb_cluster::RoutingTable;
use nodedb_physical::physical_plan::document::merge_types::MergeClauseKind;
use nodedb_physical::physical_plan::{
    DocumentOp, DocumentPageSource, GraphOp, MetaOp, ReturningColumns, ReturningSpec, RowSource,
    StagedClassifyPage,
};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_query::SqlExpr;
use nodedb_types::{
    CloneOrigin, CloneStatus, CollectionKey, DatabaseId, Lsn, QualifiedCollection, ReturningItem,
    RlsWriteCheck, SystemTimeScope, TenantId,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
use crate::control::lease::QueryLeaseScope;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};
use crate::control::security::catalog::{MaterializedSumDef, PeriodLockDef, StoredCollection};
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadSetEntry};
use crate::control::server::shared::session::{DmlTxnCtx, SessionId, SessionStore};
use crate::control::state::SharedState;
use crate::types::{RequestId, VShardId};
use crate::wal::WalManager;

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_merge_stage_paged_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn make_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("merge-stage-paged.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    for name in ["dst", "src"] {
        let c = StoredCollection::stamped_for_test(1, name, "owner");
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &c)
            .expect("put collection");
    }
    state
}

fn merge_task(target: &str, returning: Option<ReturningSpec>) -> PhysicalTask {
    let vshard_id = CollectionKey::from_qualified_str(DatabaseId::DEFAULT, target)
        .expect("key")
        .vshard();
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id,
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, target),
            source: RowSource::DocumentPages(DocumentPageSource {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                offset: 0,
                limit: Some(0),
                column_map: Vec::new(),
            }),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            clauses: vec![
                nodedb_physical::physical_plan::document::merge_types::MergeClauseOp {
                    kind: MergeClauseKind::Matched,
                    extra_predicate: Vec::new(),
                    action: MergeActionOp::Delete,
                },
            ],
            returning,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: SystemTimeScope::Current,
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
    events: TriggerEvents,
) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
        collection: "dst".into(),
        timing,
        events,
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
fn eligibility_checks_returning_triggers_clones_edges_and_sums() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = make_state(&dir);
    let id = identity();
    let auth = AuthContext::from_identity(&id, "test-session".into());
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5420".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let task = merge_task("dst", None);

    let can = |f, s| {
        can_stage_merge_dp(&make_ctx(&state, &id, &auth, &txn, &lease, f, s), &task).expect("ok")
    };
    assert!(can(true, true));
    assert!(!can(true, false));

    // `MERGE ... RETURNING` preserves source-join output order via expand_staged_merge.
    let with_ret = merge_task(
        "dst",
        Some(ReturningSpec {
            columns: ReturningColumns::Named(vec![ReturningItem::Column {
                name: "id".into(),
                alias: None,
            }]),
            precommit: None,
        }),
    );
    assert!(
        !can_stage_merge_dp(
            &make_ctx(&state, &id, &auth, &txn, &lease, true, true),
            &with_ret,
        )
        .expect("returning blocked")
    );

    // Row trigger on any MERGE event (UPDATE/DELETE/INSERT) blocks DP stage.
    state.trigger_registry.register(trigger(
        "after_stmt",
        TriggerTiming::After,
        TriggerExecutionMode::Sync,
        TriggerGranularity::Statement,
        TriggerEvents {
            on_insert: false,
            on_update: true,
            on_delete: true,
        },
    ));
    assert!(can(true, true));
    state.trigger_registry.register(trigger(
        "after_row_del",
        TriggerTiming::After,
        TriggerExecutionMode::Sync,
        TriggerGranularity::Row,
        TriggerEvents {
            on_insert: false,
            on_update: false,
            on_delete: true,
        },
    ));
    assert!(!can(true, true));
    assert!(can(false, true));
    state
        .trigger_registry
        .unregister(DatabaseId::DEFAULT, 1, "after_row_del");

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
    assert!(!can(true, true));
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
    assert!(!can(true, true));
    coll.period_lock = None;
    coll.has_implicit_edges = true;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put edges");
    assert!(!can(true, true));
    coll.has_implicit_edges = false;
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("clear flags");

    let mut sum_target = StoredCollection::stamped_for_test(1, "totals", "owner");
    sum_target.materialized_sums.push(MaterializedSumDef {
        target_collection: "totals".into(),
        target_column: "total".into(),
        source_collection: "dst".into(),
        join_column: "tid".into(),
        value_expr: SqlExpr::Column("n".into()),
    });
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &sum_target)
        .expect("put sum");
    state.schema_version.bump();
    assert!(!can(true, true));
}

#[test]
fn eligibility_checks_session_isolation_and_local_leader() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut state = make_state(&dir);
    let id = identity();
    let auth = AuthContext::from_identity(&id, "test-session".into());
    let sessions = SessionStore::new();
    let addr: std::net::SocketAddr = "127.0.0.1:5421".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let task = merge_task("dst", None);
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
        !can_stage_merge_dp(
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
            vshard_id: target_vshard,
            database_id: DatabaseId::DEFAULT,
            plan: PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges: Vec::new() }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        },
    ));
    assert!(
        !can_stage_merge_dp(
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
        !can_stage_merge_dp(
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
        !can_stage_merge_dp(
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
    let addr: std::net::SocketAddr = "127.0.0.1:5422".parse().expect("addr");
    sessions.ensure_session(addr);
    sessions.begin(addr).expect("begin");
    let txn = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(addr),
    };
    let lease = Arc::new(QueryLeaseScope::empty());
    let ctx = make_ctx(&state, &id, &auth, &txn, &lease, true, true);
    let missing = merge_task("missing_target", None);

    let res = stage_merge_paged(&ctx, missing, |_task| async {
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

    let empty = merge_task("dst", None);
    let outcome = stage_merge_paged(&ctx, empty, |task| async move {
        assert!(matches!(
            task.plan,
            PhysicalPlan::Meta(MetaOp::ClassifyStagedWrite {
                stage_direct: true,
                part: 0,
                ..
            })
        ));
        let page = StagedClassifyPage {
            part: 0,
            eof: true,
            direct_affected: 2,
            direct_returning: Vec::new(),
            updates: Vec::new(),
            deletes: Vec::new(),
            inserts: Vec::new(),
        };
        Ok(Response {
            request_id: RequestId::new(1),
            status: Status::Ok,
            attempt: 1,
            partial: false,
            payload: Payload::from_vec(zerompk::to_msgpack_vec(&page).expect("encode")),
            watermark_lsn: Lsn::ZERO,
            read_vshards: Default::default(),
            error_code: None,
            stage_vote: None,
            write_set: Vec::new(),
            read_surrogates: None,
        })
    })
    .await
    .expect("empty source merge outcome");
    assert_eq!(outcome.affected, 2);
    assert_eq!(sessions.dp_staged_markers(addr).len(), 1);
}
