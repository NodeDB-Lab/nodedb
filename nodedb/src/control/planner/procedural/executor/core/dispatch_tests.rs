use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::DatabaseId;

use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide};
use crate::bridge::envelope::{ErrorCode, Payload, PhysicalPlan, Response, Status};
use crate::control::cluster::test_one_node::{OneNodeCluster, boot_with_core};
use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::core::{
    AtomicBody, CrossShardOrigin, StatementExecutor,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::collection::create::handler::create_collection;
use crate::control::server::shared::ddl::neutral::collection::create::request::CreateCollectionRequest;
use crate::control::state::SharedState;
use crate::types::{Lsn, TenantId};

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "cross_shard_origin_test",
        TenantId::new(1),
        vec![],
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

/// Create `name` as a `document_strict` collection with
/// `id TEXT PRIMARY KEY, val INT` in `database_id`.
async fn create_strict(state: &Arc<SharedState>, name: &str, database_id: DatabaseId) {
    let columns = vec![
        ("id".to_string(), "TEXT PRIMARY KEY".to_string()),
        ("val".to_string(), "INT".to_string()),
    ];
    let req = CreateCollectionRequest {
        name,
        engine: Some("document_strict"),
        columns: &columns,
        options: &[],
        flags: &[],
        balanced_raw: None,
        if_not_exists: false,
    };
    create_collection(state, &test_identity(), &req, database_id)
        .await
        .unwrap_or_else(|e| panic!("create_collection({name}) failed: {e:?}"));
}

/// How the fake core answers everything that is not a staged write.
#[derive(Clone, Copy)]
enum OtherRequests {
    Succeed,
    Fail,
}

/// A fake Data-Plane core the one-node cluster applies its Raft entries
/// through. A staged write answers with one affected row. It records the
/// staged writes and overlay releases it sees, in order.
#[derive(Clone)]
struct FakeCore {
    seen: Arc<Mutex<Vec<&'static str>>>,
    fail_other: Arc<AtomicBool>,
}

impl FakeCore {
    fn new() -> Self {
        Self {
            seen: Arc::new(Mutex::new(Vec::new())),
            fail_other: Arc::new(AtomicBool::new(false)),
        }
    }

    fn seen(&self) -> Vec<&'static str> {
        self.seen.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Answer every later request that is not a staged write as `other`.
    fn answer_other(&self, other: OtherRequests) {
        self.fail_other
            .store(matches!(other, OtherRequests::Fail), Ordering::Relaxed);
    }

    fn spawn(
        &self,
        state: Arc<SharedState>,
        side: CoreChannelDataSide,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(answer(self.clone(), state, side))
    }
}

async fn answer(core: FakeCore, state: Arc<SharedState>, mut side: CoreChannelDataSide) {
    loop {
        while let Ok(request) = side.request_rx.try_pop() {
            let request = request.inner;
            let kind = match &request.plan {
                PhysicalPlan::Meta(MetaOp::StageWrite { .. }) => Some("stage"),
                PhysicalPlan::Meta(MetaOp::DropTxnOverlay { .. }) => Some("drop_overlay"),
                _ => None,
            };
            if let Some(kind) = kind {
                core.seen
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(kind);
            }
            let (status, payload, error_code) = match kind {
                Some("stage") => (
                    Status::Ok,
                    crate::data::executor::response_codec::encode_count("affected", 1)
                        .expect("count payload"),
                    None,
                ),
                _ if core.fail_other.load(Ordering::Relaxed) => (
                    Status::Error,
                    Vec::new(),
                    Some(Box::new(ErrorCode::Internal {
                        detail: "fake core refuses".into(),
                    })),
                ),
                _ => (Status::Ok, Vec::new(), None),
            };
            let response = Response {
                request_id: request.request_id,
                status,
                attempt: 1,
                partial: false,
                payload: Payload::from_vec(payload),
                watermark_lsn: Lsn::ZERO,
                error_code,
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            };
            side.response_tx
                .try_push(BridgeResponse { inner: response })
                .expect("fake core response queue has capacity");
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
}

/// A one-node cluster whose Data Plane is `core`, with every name in
/// `collections` created in the default database.
async fn node_with_collections(core: &FakeCore, collections: &[&str]) -> OneNodeCluster {
    let spawner = core.clone();
    let cluster = boot_with_core(|_| {}, move |state, side| spawner.spawn(state, side)).await;
    for name in collections {
        create_strict(&cluster.state, name, DatabaseId::DEFAULT).await;
    }
    cluster
}

/// The WAL's data records at or above `from`: row writes and committed
/// transaction redo.
fn data_records_since(state: &SharedState, from: Lsn) -> usize {
    use nodedb_wal::record::RecordType;
    state.wal.sync().expect("sync wal");
    state
        .wal
        .replay()
        .expect("read wal")
        .into_iter()
        .filter(|record| record.header.lsn >= from.as_u64())
        .filter(|record| {
            matches!(
                RecordType::from_raw(record.logical_record_type()),
                Some(RecordType::Put | RecordType::Delete | RecordType::TransactionRedo)
            )
        })
        .count()
}

/// Register `name` as a durable topic in `database_id`.
fn register_topic(state: &SharedState, name: &str, database_id: DatabaseId) {
    let topic = crate::event::topic::TopicDef {
        tenant_id: 1,
        name: name.into(),
        retention: crate::event::cdc::stream_def::RetentionConfig::default(),
        owner: "cross_shard_origin_test".into(),
        created_at: 0,
        database_id,
        last_sequence: 0,
        last_lsn: 0,
        last_epoch: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    // A topic exists only once it is durable: PUBLISH revalidates the
    // catalog row under the lifecycle lock before it accepts a message,
    // so registering the runtime definition alone is not a live topic.
    state
        .credentials
        .catalog()
        .put_ep_topic(&topic)
        .expect("persist topic");
    state.ep_topic_registry.register(topic);
}

/// A trigger-body executor carrying a source-write origin.
fn trigger_executor(state: &SharedState) -> StatementExecutor<'_> {
    StatementExecutor::with_source(
        state,
        test_identity(),
        TenantId::new(1),
        0,
        crate::event::EventSource::Trigger,
    )
    .with_atomic_body(AtomicBody::trigger("probe"))
    .with_cross_shard_origin(CrossShardOrigin {
        source_lsn: 100,
        source_sequence: 7,
        source_vshard: 999,
        source_collection: "src_probe".to_string(),
    })
}

fn parse(sql: &str) -> crate::control::planner::procedural::ast::ProceduralBlock {
    crate::control::planner::procedural::parse_block(sql)
        .unwrap_or_else(|e| panic!("parse {sql}: {e}"))
}

/// Writes this node's cross-shard dispatcher holds for another node. A
/// one-node cluster homes every collection here, so it never holds one.
fn pending(state: &SharedState) -> usize {
    state
        .cross_shard
        .dispatcher
        .as_ref()
        .expect("the cluster wiring installs the dispatcher")
        .total_pending()
}

/// PUBLISH and DML both keep the executor's explicit database instead of
/// falling back to `DatabaseId::DEFAULT`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn procedural_publish_and_dml_use_explicit_non_default_database() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &[]).await;
    let state = &cluster.state;
    let database_id = DatabaseId::new(9);
    let mut database = crate::control::security::catalog::DatabaseDescriptor::default_db();
    database.id = database_id;
    database.name = "scoped_database".into();
    state
        .credentials
        .catalog()
        .put_database(&database)
        .expect("add the scoped database");
    create_strict(state, "scoped_orders", database_id).await;
    register_topic(state, "scoped_events", database_id);

    let executor = StatementExecutor::with_source_in_database(
        state,
        test_identity(),
        TenantId::new(1),
        database_id,
        0,
        crate::event::EventSource::User,
    );

    executor
        .execute_sql(
            "PUBLISH TO scoped_events '{\"kind\":\"created\"}'",
            &RowBindings::empty(),
        )
        .await
        .expect("PUBLISH must resolve the topic in the executor database");
    executor
        .execute_sql(
            "INSERT INTO scoped_orders (id, val) VALUES ('scoped', 1)",
            &RowBindings::empty(),
        )
        .await
        .expect("DML must plan and stage against the executor database");
    executor.discard_transaction_buffer().await;
    drop(executor);
    cluster.shutdown().await;
}

/// A local write stages into the overlay at its statement, before the next
/// statement plans. Nothing reaches the WAL until COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_write_stages_at_its_statement() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &["cs_stage_local"]).await;
    let state = &cluster.state;
    let lsn_before = state.wal.next_lsn();
    let executor = trigger_executor(state);

    executor
        .execute_sql(
            "INSERT INTO cs_stage_local (id, val) VALUES ('local', 1)",
            &RowBindings::empty(),
        )
        .await
        .expect("the local write stages");

    assert_eq!(
        core.seen(),
        vec!["stage"],
        "staged before the statement returns"
    );
    assert_eq!(
        data_records_since(state, lsn_before),
        0,
        "nothing is WAL-appended"
    );
    assert_eq!(pending(state), 0, "a local write is never queued remotely");
    executor.discard_transaction_buffer().await;
    drop(executor);
    cluster.shutdown().await;
}

/// An executor dropped with its transaction open (its future cancelled)
/// releases the staging overlay on a spawned rollback.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_open_transaction_releases_its_overlay() {
    let core = FakeCore::new();
    // The spawned rollback takes its owned handle to the state through
    // the node's gateway.
    let cluster = node_with_collections(&core, &["cs_drop_local"]).await;
    let state = &cluster.state;
    let tgt = "cs_drop_local";

    let executor = trigger_executor(state);
    executor
        .execute_sql(
            &format!("INSERT INTO {tgt} (id, val) VALUES ('dropped', 1)"),
            &RowBindings::empty(),
        )
        .await
        .expect("the local write stages");
    drop(executor);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !core.seen().contains(&"drop_overlay") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the dropped transaction never released its overlay: {:?}",
            core.seen()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    cluster.shutdown().await;
}

/// A body whose local COMMIT fails reports the refusal and queues
/// nothing for another node.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_refused_local_commit_fails_the_body() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &["cs_wait_local"]).await;
    let state = &cluster.state;
    let executor = trigger_executor(state);
    executor
        .execute_sql(
            "INSERT INTO cs_wait_local (id, val) VALUES ('l', 1)",
            &RowBindings::empty(),
        )
        .await
        .expect("the local write stages");

    core.answer_other(OtherRequests::Fail);
    let committed =
        tokio::time::timeout(Duration::from_secs(5), executor.flush_transaction_buffer())
            .await
            .expect("the refused COMMIT returns");
    core.answer_other(OtherRequests::Succeed);
    assert!(committed.is_err(), "the fake core refuses the COMMIT");
    assert_eq!(pending(state), 0, "a refused body queues nothing");
    drop(executor);
    cluster.shutdown().await;
}

/// A body whose second statement fails WAL-appends nothing and rolls its
/// staged write back out of the overlay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_body_leaves_no_local_write() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &["cs_fail_local"]).await;
    let state = &cluster.state;
    let lsn_before = state.wal.next_lsn();

    let executor = trigger_executor(state);
    let block = parse(
        "BEGIN INSERT INTO cs_fail_local (id, val) VALUES ('a', 1); \
         INSERT INTO cs_fail_missing (id, val) VALUES ('b', 2); END",
    );
    let result = tokio::time::timeout(
        Duration::from_secs(5),
        executor.execute_block(&block, &RowBindings::empty()),
    )
    .await
    .expect("a failed body returns");
    assert!(
        result.is_err(),
        "the second statement's collection is missing"
    );

    assert_eq!(
        data_records_since(state, lsn_before),
        0,
        "nothing is WAL-appended"
    );
    let seen = core.seen();
    assert_eq!(
        seen.first(),
        Some(&"stage"),
        "the first write staged: {seen:?}"
    );
    assert!(
        seen.contains(&"drop_overlay"),
        "the failed body releases its overlay: {seen:?}"
    );
    assert_eq!(pending(state), 0);
    drop(executor);
    cluster.shutdown().await;
}

/// COMMIT and ROLLBACK are refused inside a trigger body. SAVEPOINT is
/// allowed, and a stored procedure still accepts COMMIT.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transaction_control_is_refused_in_trigger_bodies() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &[]).await;
    let state = &cluster.state;

    for statement in ["COMMIT", "ROLLBACK"] {
        let result = trigger_executor(state)
            .execute_block(
                &parse(&format!("BEGIN {statement}; END")),
                &RowBindings::empty(),
            )
            .await;
        assert!(
            matches!(result, Err(crate::Error::NotInTransactionBlock { .. })),
            "{statement} in a trigger body must be refused, got {result:?}"
        );
    }

    let savepoints = trigger_executor(state);
    savepoints
        .execute_savepoint("sp1")
        .await
        .expect("SAVEPOINT is allowed in a trigger body");
    savepoints
        .execute_rollback_to("sp1")
        .await
        .expect("ROLLBACK TO is allowed in a trigger body");
    savepoints
        .execute_release_savepoint("sp1")
        .await
        .expect("RELEASE SAVEPOINT is allowed in a trigger body");
    savepoints.discard_transaction_buffer().await;
    drop(savepoints);

    StatementExecutor::with_source(
        state,
        test_identity(),
        TenantId::new(1),
        0,
        crate::event::EventSource::User,
    )
    .execute_block(&parse("BEGIN COMMIT; END"), &RowBindings::empty())
    .await
    .expect("a stored procedure accepts COMMIT");
    cluster.shutdown().await;
}

/// A shipped block never carries PUBLISH: its origin publishes from its
/// own commit. One that does is refused before anything applies, so the
/// receiver never holds a publish it owes after its commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_shipped_block_refuses_publish() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &["shipped_rows"]).await;
    let state = &cluster.state;
    register_topic(state, "shipped_events", DatabaseId::DEFAULT);

    let result = StatementExecutor::with_source(
        state,
        test_identity(),
        TenantId::new(1),
        1,
        crate::event::EventSource::Trigger,
    )
    .with_atomic_body(AtomicBody::CrossShardApply)
    .execute_block(
        &parse("BEGIN PUBLISH TO shipped_events 'x'; END"),
        &RowBindings::empty(),
    )
    .await;
    assert!(
        matches!(result, Err(crate::Error::BadRequest { .. })),
        "{result:?}"
    );
    cluster.shutdown().await;
}

/// Server-run internal-service execution enforces the closed statement
/// allowlist, rejecting admin DDL/DCL with `RejectedAuthz` (`42501`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_service_body_refuses_disallowed_ddl() {
    let core = FakeCore::new();
    let cluster = node_with_collections(&core, &[]).await;
    let state = &cluster.state;

    for sql in [
        "BEGIN CREATE COLLECTION rogue_tbl; END",
        "BEGIN GRANT ROLE tenant_admin TO anyone; END",
        "BEGIN CONVERT COLLECTION anything TO kv; END",
    ] {
        let result = StatementExecutor::with_source(
            state,
            test_identity(),
            TenantId::new(1),
            0,
            crate::event::EventSource::Trigger,
        )
        .execute_block(&parse(sql), &RowBindings::empty())
        .await;
        assert!(
            matches!(result, Err(crate::Error::RejectedAuthz { .. })),
            "'{sql}' under internal service must fail with RejectedAuthz, got {result:?}"
        );
    }

    // Direct client (non-internal-service) identity is not restricted by the
    // server-run body closed allowlist.
    let direct_user = AuthenticatedIdentity::new_regular(
        42,
        "direct_caller",
        TenantId::new(1),
        crate::control::security::identity::AuthMethod::Trust,
        vec![crate::control::security::identity::Role::TenantAdmin],
        None,
        AuthenticatedIdentity::default_database_set(false),
    );
    StatementExecutor::with_source(
        state,
        direct_user,
        TenantId::new(1),
        0,
        crate::event::EventSource::User,
    )
    .execute_block(
        &parse("BEGIN CREATE COLLECTION direct_call_ok; END"),
        &RowBindings::empty(),
    )
    .await
    .expect("direct non-internal execution may still run DDL");

    cluster.shutdown().await;
}

/// A PUBLISH in a body that fails is never sent. The same PUBLISH in a
/// body that succeeds is sent once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publish_in_a_failed_body_is_never_sent() {
    let core = FakeCore::new();
    // One node homes every collection, so the body commits on this
    // node's own apply.
    let cluster = node_with_collections(&core, &["body_rows"]).await;
    let state = &cluster.state;
    register_topic(state, "body_events", DatabaseId::DEFAULT);
    let mut messages = state
        .ep_topic_registry
        .sender(DatabaseId::DEFAULT, 1, "body_events")
        .expect("topic sender")
        .subscribe();

    let failed = trigger_executor(state)
        .execute_block(
            &parse("BEGIN PUBLISH TO body_events 'rolled back'; RAISE EXCEPTION 'boom'; END"),
            &RowBindings::empty(),
        )
        .await;
    assert!(failed.is_err(), "the body raises");
    assert!(
        committed_publishes(state).is_empty(),
        "a rolled-back body commits no message"
    );

    trigger_executor(state)
        .execute_block(
            &parse("BEGIN PUBLISH TO body_events 'committed'; END"),
            &RowBindings::empty(),
        )
        .await
        .expect("the body commits");
    let committed = committed_publishes(state);
    assert_eq!(committed.len(), 1, "the message commits once");
    assert_eq!(committed[0].topic, "body_events");
    assert_eq!(committed[0].payload, "committed");
    assert!(
        messages.try_recv().is_err(),
        "the body sends nothing itself: the Event Plane delivers the committed message"
    );
    drop(messages);
    cluster.shutdown().await;
}

/// Every `PUBLISH TO` message the node's WAL holds in a committed redo
/// record, in WAL order.
fn committed_publishes(state: &SharedState) -> Vec<crate::wal::RedoPublish> {
    state.wal.sync().expect("sync wal");
    state
        .wal
        .replay()
        .expect("read wal")
        .into_iter()
        .filter(|record| {
            nodedb_wal::record::RecordType::from_raw(record.logical_record_type())
                == Some(nodedb_wal::record::RecordType::TransactionRedo)
        })
        .flat_map(|record| {
            crate::wal::RedoRecord::from_bytes(&record.payload)
                .expect("decode redo record")
                .publishes
        })
        .collect()
}
