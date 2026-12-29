// SPDX-License-Identifier: BUSL-1.1

//! Generated columns and typeguards evaluate on typed `nodedb_types::Value`
//! rows across bulk updates, `UPDATE ... FROM`, transactional staged updates,
//! and transactional `ON CONFLICT DO UPDATE` so `DECIMAL` comparisons and
//! 28-digit arithmetic never degrade through JSON strings.

use crate::harness::TestServer;

const BIG_AMOUNT: &str = "123456789012345678.90";
const BIG_PLUS1: &str = "123456789012345679.90";

async fn check_engine(server: &TestServer, engine: &str, prefix: &str) {
    let t = format!("{prefix}_t");
    let s = format!("{prefix}_s");
    for sql in [
        format!(
            "CREATE COLLECTION {t} (id TEXT PRIMARY KEY, amount DECIMAL(28,2), lim DECIMAL(28,2), \
             plus1 DECIMAL(28,2) GENERATED ALWAYS AS (amount + 1) STORED, \
             over_lim INT GENERATED ALWAYS AS (CASE WHEN amount >= lim THEN 1 ELSE 0 END) STORED) \
             WITH (engine='{engine}')"
        ),
        format!(
            "CREATE COLLECTION {s} (id TEXT PRIMARY KEY, delta DECIMAL(28,2)) \
             WITH (engine='{engine}')"
        ),
        format!(
            "INSERT INTO {t} (id, amount, lim) VALUES \
             ('bk', 1.00, 9.00), ('bk2', 1.00, 9.00), \
             ('uf', 1.00, 9.00), ('uf2', 1.00, 9.00), \
             ('tx', 1.00, 9.00), ('tx2', 1.00, 9.00), \
             ('up', 1.00, 9.00), ('up2', 1.00, 9.00)"
        ),
        format!("INSERT INTO {s} (id, delta) VALUES ('uf', 9.00), ('uf2', 123456789012345677.90)"),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // Bulk (predicate) update: 10.00 >= 9.00 and 28-digit DECIMAL + 1.
    server
        .exec(&format!(
            "UPDATE {t} SET amount = 10.00 WHERE id >= 'bk' AND id <= 'bk'"
        ))
        .await
        .expect("bulk update 10.00");
    server
        .exec(&format!(
            "UPDATE {t} SET amount = {BIG_AMOUNT} WHERE id >= 'bk2' AND id <= 'bk2'"
        ))
        .await
        .expect("bulk update big decimal");

    // UPDATE ... FROM.
    server
        .exec(&format!(
            "UPDATE {t} AS t SET amount = t.amount + s.delta FROM {s} AS s WHERE t.id = s.id"
        ))
        .await
        .expect("update from");

    // Inside BEGIN: check read-your-own-writes BEFORE commit as well as after.
    server.exec("BEGIN").await.expect("begin");
    server
        .exec(&format!("UPDATE {t} SET amount = 10.00 WHERE id = 'tx'"))
        .await
        .expect("txn update 10.00");
    server
        .exec(&format!(
            "UPDATE {t} SET amount = {BIG_AMOUNT} WHERE id = 'tx2'"
        ))
        .await
        .expect("txn update big decimal");
    server
        .exec(&format!(
            "INSERT INTO {t} (id, amount, lim) VALUES ('up', 10.00, 9.00) \
             ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount"
        ))
        .await
        .expect("txn upsert 10.00");
    server
        .exec(&format!(
            "INSERT INTO {t} (id, amount, lim) VALUES ('up2', {BIG_AMOUNT}, 9.00) \
             ON CONFLICT (id) DO UPDATE SET amount = EXCLUDED.amount"
        ))
        .await
        .expect("txn upsert big decimal");

    let staged = server
        .query_rows(&format!(
            "SELECT id, plus1, over_lim FROM {t} WHERE id IN ('tx', 'tx2', 'up', 'up2') ORDER BY id"
        ))
        .await
        .expect("staged read before commit");
    assert_eq!(
        staged,
        [
            ["tx", "11.00", "1"],
            ["tx2", BIG_PLUS1, "1"],
            ["up", "11.00", "1"],
            ["up2", BIG_PLUS1, "1"],
        ]
    );
    server.exec("COMMIT").await.expect("commit");

    let committed = server
        .query_rows(&format!("SELECT id, plus1, over_lim FROM {t} ORDER BY id"))
        .await
        .expect("committed read");
    assert_eq!(
        committed,
        [
            ["bk", "11.00", "1"],
            ["bk2", BIG_PLUS1, "1"],
            ["tx", "11.00", "1"],
            ["tx2", BIG_PLUS1, "1"],
            ["uf", "11.00", "1"],
            ["uf2", BIG_PLUS1, "1"],
            ["up", "11.00", "1"],
            ["up2", BIG_PLUS1, "1"],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn generated_columns_keep_decimal_precision_and_order_across_update_routes() {
    let server = TestServer::start().await;
    check_engine(&server, "document_strict", "gc_tu_st").await;
    check_engine(&server, "document_schemaless", "gc_tu_sl").await;
}
