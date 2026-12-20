// SPDX-License-Identifier: BUSL-1.1

//! Standalone integration tests for Issue #644:
//! - `IF NOT EXISTS` fast-path fires zero schema barriers across DDL families.
//! - Transactional DDL batch coalesces barriers on COMMIT.
//! - Mixed same-txn CREATE + INSERT + SELECT + COMMIT/ROLLBACK.
//! - CREATE -> DROP -> COMMIT and CREATE -> DROP -> CREATE -> COMMIT.
//! - Soft-dropped collection + `CREATE COLLECTION IF NOT EXISTS` recreates it.
//! - `CREATE INDEX IF NOT EXISTS` on wrong collection returns `42710`.
//! - Concurrent `CREATE COLLECTION / RLS POLICY IF NOT EXISTS` produces zero 42P07/42710.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_test_support::pgwire_harness::TestServer;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

struct BarrierCounter {
    count: Arc<AtomicU64>,
}

struct MessageChecker {
    found: bool,
}

impl tracing::field::Visit for MessageChecker {
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "message" && value == "schema_version_barrier_acquired" {
            self.found = true;
        }
    }

    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let inner = format!("{value:?}");
            if inner.trim_matches('"') == "schema_version_barrier_acquired" {
                self.found = true;
            }
        }
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for BarrierCounter {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().target() == "nodedb::schema_barrier" {
            let mut checker = MessageChecker { found: false };
            event.record(&mut checker);
            if checker.found {
                self.count.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

fn install_barrier_counter() -> Arc<AtomicU64> {
    let count = Arc::new(AtomicU64::new(0));
    let _ = tracing_subscriber::registry()
        .with(BarrierCounter {
            count: Arc::clone(&count),
        })
        .try_init();
    count
}

#[tokio::test]
async fn ddl_if_not_exists_zero_barrier() {
    let barriers = install_barrier_counter();
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION c_ine (id INTEGER PRIMARY KEY, x INTEGER, s TEXT)")
        .await
        .expect("create collection");
    srv.exec("CREATE INDEX idx_c_ine_x ON c_ine (x)")
        .await
        .expect("create secondary index");
    srv.exec("CREATE RLS POLICY p_ine ON c_ine FOR READ USING (x > 0)")
        .await
        .expect("create rls policy");
    srv.exec("CREATE CHANGE STREAM cs_ine ON c_ine")
        .await
        .expect("create change stream");
    srv.exec("CREATE CONSUMER GROUP cg_ine ON cs_ine")
        .await
        .expect("create consumer group");

    barriers.store(0, Ordering::SeqCst);

    srv.exec("CREATE COLLECTION IF NOT EXISTS c_ine (id INTEGER PRIMARY KEY, x INTEGER, s TEXT)")
        .await
        .expect("create collection if not exists");
    srv.exec("CREATE INDEX IF NOT EXISTS idx_c_ine_x ON c_ine (x)")
        .await
        .expect("create index if not exists");
    srv.exec("CREATE RLS POLICY IF NOT EXISTS p_ine ON c_ine FOR READ USING (x > 0)")
        .await
        .expect("create rls policy if not exists");
    srv.exec("CREATE CHANGE STREAM IF NOT EXISTS cs_ine ON c_ine")
        .await
        .expect("create change stream if not exists");
    srv.exec("CREATE CONSUMER GROUP IF NOT EXISTS cg_ine ON cs_ine")
        .await
        .expect("create consumer group if not exists");

    assert_eq!(
        barriers.load(Ordering::SeqCst),
        0,
        "IF NOT EXISTS no-ops must not fire schema_version_barrier"
    );
}

#[tokio::test]
async fn ddl_batch_txn_single_barrier() {
    let barriers = install_barrier_counter();
    let srv = TestServer::start().await;

    barriers.store(0, Ordering::SeqCst);

    srv.exec("BEGIN").await.expect("begin");
    srv.exec("CREATE COLLECTION c_batch_1 (id INTEGER PRIMARY KEY, x INTEGER)")
        .await
        .expect("create c_batch_1");
    srv.exec("CREATE INDEX idx_b1_x ON c_batch_1 (x)")
        .await
        .expect("create idx_b1_x");
    srv.exec("CREATE COLLECTION c_batch_2 (id INTEGER PRIMARY KEY, y INTEGER)")
        .await
        .expect("create c_batch_2");
    srv.exec("CREATE INDEX idx_b2_y ON c_batch_2 (y)")
        .await
        .expect("create idx_b2_y");
    srv.exec("COMMIT").await.expect("commit");

    assert_eq!(
        barriers.load(Ordering::SeqCst),
        1,
        "batched DDL txn must coalesce collection registrations into one barrier"
    );

    srv.exec("INSERT INTO c_batch_1 (id, x) VALUES (1, 10)")
        .await
        .expect("insert c_batch_1");
    srv.exec("INSERT INTO c_batch_2 (id, y) VALUES (1, 20)")
        .await
        .expect("insert c_batch_2");
}

#[tokio::test]
async fn ddl_txn_mixed_same_txn_ops() {
    let srv = TestServer::start().await;

    srv.exec("BEGIN").await.expect("begin commit");
    srv.exec("CREATE COLLECTION c_mix (id INTEGER PRIMARY KEY, v INTEGER)")
        .await
        .expect("create c_mix");
    srv.exec("INSERT INTO c_mix (id, v) VALUES (1, 42)")
        .await
        .expect("insert c_mix");
    srv.exec("SELECT id, v FROM c_mix")
        .await
        .expect("select c_mix");
    srv.exec("COMMIT").await.expect("commit c_mix");

    srv.exec("BEGIN").await.expect("begin rollback");
    srv.exec("CREATE COLLECTION c_mix_rb (id INTEGER PRIMARY KEY, v INTEGER)")
        .await
        .expect("create c_mix_rb");
    srv.exec("INSERT INTO c_mix_rb (id, v) VALUES (1, 99)")
        .await
        .expect("insert c_mix_rb");
    srv.exec("ROLLBACK").await.expect("rollback c_mix_rb");

    let err = srv.exec("SELECT id FROM c_mix_rb").await;
    assert!(err.is_err(), "rolled-back collection must not exist");
}

#[tokio::test]
async fn ddl_txn_create_drop_recreate() {
    let srv = TestServer::start().await;

    srv.exec("BEGIN").await.expect("begin drop");
    srv.exec("CREATE COLLECTION c_cdr (id INTEGER PRIMARY KEY)")
        .await
        .expect("create c_cdr");
    srv.exec("DROP COLLECTION c_cdr").await.expect("drop c_cdr");
    srv.exec("COMMIT").await.expect("commit drop");

    assert!(
        srv.exec("SELECT id FROM c_cdr").await.is_err(),
        "CREATE->DROP->COMMIT must not resurrect collection"
    );

    srv.exec("BEGIN").await.expect("begin recreate");
    srv.exec("CREATE COLLECTION c_cdr2 (id INTEGER PRIMARY KEY)")
        .await
        .expect("create c_cdr2");
    srv.exec("DROP COLLECTION c_cdr2")
        .await
        .expect("drop c_cdr2");
    srv.exec("CREATE COLLECTION c_cdr2 (id INTEGER PRIMARY KEY, v INTEGER)")
        .await
        .expect("recreate c_cdr2");
    srv.exec("COMMIT").await.expect("commit recreate");

    srv.exec("INSERT INTO c_cdr2 (id, v) VALUES (1, 7)")
        .await
        .expect("insert recreated c_cdr2");
}

#[tokio::test]
async fn ddl_soft_dropped_collection_if_not_exists_recreates() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION c_soft (id INTEGER PRIMARY KEY)")
        .await
        .expect("create c_soft");
    srv.exec("DROP COLLECTION c_soft")
        .await
        .expect("soft drop c_soft");
    srv.exec("CREATE COLLECTION IF NOT EXISTS c_soft (id INTEGER PRIMARY KEY, x INTEGER)")
        .await
        .expect("recreate soft-dropped collection");
    srv.exec("INSERT INTO c_soft (id, x) VALUES (1, 5)")
        .await
        .expect("insert into recreated c_soft");
}

#[tokio::test]
async fn ddl_index_if_not_exists_wrong_collection_rejected() {
    let srv = TestServer::start().await;

    srv.exec("CREATE COLLECTION coll_a (id INTEGER PRIMARY KEY, x INTEGER)")
        .await
        .expect("create coll_a");
    srv.exec("CREATE COLLECTION coll_b (id INTEGER PRIMARY KEY, x INTEGER)")
        .await
        .expect("create coll_b");
    srv.exec("CREATE INDEX idx_shared ON coll_a (x)")
        .await
        .expect("create idx_shared on coll_a");

    let err = srv
        .exec("CREATE INDEX IF NOT EXISTS idx_shared ON coll_b (x)")
        .await
        .expect_err("same index name on different collection must fail with 42710");
    assert!(
        err.to_string().contains("already exists"),
        "unexpected error: {err}"
    );
}

#[tokio::test]
async fn ddl_concurrent_if_not_exists_no_42p07() {
    let srv = Arc::new(TestServer::start().await);
    let mut handles = Vec::new();
    for _ in 0..15 {
        let srv = Arc::clone(&srv);
        handles.push(tokio::spawn(async move {
            srv.exec("CREATE COLLECTION IF NOT EXISTS c_conc (id INTEGER PRIMARY KEY, x INTEGER)")
                .await
                .expect("concurrent CREATE COLLECTION IF NOT EXISTS must not fail");
            srv.exec("CREATE RLS POLICY IF NOT EXISTS p_conc ON c_conc FOR READ USING (x > 0)")
                .await
                .expect("concurrent CREATE RLS POLICY IF NOT EXISTS must not fail");
        }));
    }
    for h in handles {
        h.await.expect("task join");
    }
}
