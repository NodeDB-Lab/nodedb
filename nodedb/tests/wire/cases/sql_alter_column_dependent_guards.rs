// SPDX-License-Identifier: BUSL-1.1

//! `ALTER COLLECTION ... DROP COLUMN` and `RENAME COLUMN` must refuse with
//! SQLSTATE `2BP01` when an index, constraint, or state rule references the
//! target column, and succeed once that dependent is removed.

use crate::harness::TestServer;

const DEPENDENT_OBJECTS_STILL_EXIST: &str = "2BP01";
const UNIQUE_VIOLATION: &str = "23505";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unique_index_blocks_rename_and_drop_until_index_dropped() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION items (id TEXT PRIMARY KEY, code TEXT, note TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE UNIQUE INDEX idx_items_code ON items (code)")
        .await
        .unwrap();
    server
        .exec("INSERT INTO items (id, code, note) VALUES ('1', 'A-1', 'first')")
        .await
        .unwrap();

    server
        .expect_error(
            "ALTER COLLECTION items RENAME COLUMN code TO sku",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION items DROP COLUMN code",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;

    // Duplicate insert still violates the intact unique index.
    server
        .expect_error(
            "INSERT INTO items (id, code, note) VALUES ('2', 'A-1', 'dup')",
            UNIQUE_VIOLATION,
        )
        .await;

    // Unrelated column can be renamed and dropped normally.
    server
        .exec("ALTER COLLECTION items RENAME COLUMN note TO memo")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION items DROP COLUMN memo")
        .await
        .unwrap();

    // Dropping the dependent index unblocks both RENAME and DROP.
    server.exec("DROP INDEX idx_items_code").await.unwrap();
    server
        .exec("ALTER COLLECTION items RENAME COLUMN code TO sku")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION items DROP COLUMN sku")
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn check_and_state_and_partial_index_constraints_block_alter_column() {
    let server = TestServer::start().await;

    server
        .exec(
            "CREATE COLLECTION orders (\
                id TEXT PRIMARY KEY, qty INT, status TEXT, tag TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION orders ADD CONSTRAINT chk_qty CHECK (qty > 0)")
        .await
        .unwrap();
    server
        .exec(
            "ALTER COLLECTION orders ADD CONSTRAINT flow \
             ON COLUMN status TRANSITIONS ('draft' -> 'active')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE INDEX idx_active_tag ON orders (tag) WHERE status = 'active'")
        .await
        .unwrap();

    server
        .expect_error(
            "ALTER COLLECTION orders RENAME COLUMN qty TO count",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION orders DROP COLUMN qty",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION orders RENAME COLUMN status TO phase",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;
    server
        .expect_error(
            "ALTER COLLECTION orders DROP COLUMN status",
            DEPENDENT_OBJECTS_STILL_EXIST,
        )
        .await;

    server
        .exec("DROP CONSTRAINT chk_qty ON orders")
        .await
        .unwrap();
    server
        .exec("ALTER COLLECTION orders DROP COLUMN qty")
        .await
        .unwrap();
}
