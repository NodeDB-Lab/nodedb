// SPDX-License-Identifier: BUSL-1.1

//! `TRANSITION CHECK` predicates evaluate `OLD.*` and `NEW.*` on typed row
//! values so `DECIMAL` and `DURATION` comparisons use value order rather than
//! JSON text order across point, predicate, and transactional updates.

use crate::harness::TestServer;

async fn check_engine(server: &TestServer, engine: &str, prefix: &str) {
    let t = format!("{prefix}_amt");
    server
        .exec(&format!(
            "CREATE COLLECTION {t} (id TEXT PRIMARY KEY, amount DECIMAL(12,2)) \
             WITH (engine='{engine}')"
        ))
        .await
        .expect("create amount collection");
    server
        .exec(&format!(
            "ALTER COLLECTION {t} ADD TRANSITION CHECK mono_amt (NEW.amount >= OLD.amount)"
        ))
        .await
        .expect("add transition check");
    server
        .exec(&format!(
            "INSERT INTO {t} (id, amount) VALUES ('pt', 9.00), ('bk', 9.00), ('tx', 9.00), ('hi', 100.00)"
        ))
        .await
        .expect("seed rows");

    // 9.00 -> 10.00 is a numeric increase (fails text order "10.00" < "9.00").
    server
        .exec(&format!("UPDATE {t} SET amount = 10.00 WHERE id = 'pt'"))
        .await
        .expect("point update 9.00 -> 10.00 must pass");
    server
        .exec(&format!(
            "UPDATE {t} SET amount = 10.00 WHERE id >= 'bk' AND id <= 'bk'"
        ))
        .await
        .expect("bulk update 9.00 -> 10.00 must pass");

    // Transactional update + COMMIT.
    server.exec("BEGIN").await.expect("begin");
    server
        .exec(&format!("UPDATE {t} SET amount = 10.00 WHERE id = 'tx'"))
        .await
        .expect("txn update 9.00 -> 10.00");
    server
        .exec("COMMIT")
        .await
        .expect("commit txn update 9.00 -> 10.00 must pass");

    // 100.00 -> 20.00 is a numeric decrease (passes text order "20.00" > "100.00").
    server
        .expect_error(
            &format!("UPDATE {t} SET amount = 20.00 WHERE id = 'hi'"),
            "23605",
        )
        .await;
    server
        .expect_error(
            &format!("UPDATE {t} SET amount = 20.00 WHERE id >= 'hi' AND id <= 'hi'"),
            "23605",
        )
        .await;

    let rows = server
        .query_rows(&format!("SELECT id, amount FROM {t} ORDER BY id"))
        .await
        .expect("read back rows");
    assert_eq!(
        rows,
        [
            ["bk", "10.00"],
            ["hi", "100.00"],
            ["pt", "10.00"],
            ["tx", "10.00"],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transition_check_compares_typed_decimal_and_duration() {
    let server = TestServer::start().await;
    check_engine(&server, "document_strict", "tc_typed_st").await;
    check_engine(&server, "document_schemaless", "tc_typed_sl").await;

    // Duration ordering on strict: 2 hours -> 1 day must pass; 1 day -> 2 hours must fail.
    server
        .exec(
            "CREATE COLLECTION tc_typed_dur (id TEXT PRIMARY KEY, dur DURATION) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create duration collection");
    server
        .exec("ALTER COLLECTION tc_typed_dur ADD TRANSITION CHECK mono_dur (NEW.dur >= OLD.dur)")
        .await
        .expect("add duration transition check");
    server
        .exec("INSERT INTO tc_typed_dur (id, dur) VALUES ('1', INTERVAL '2 hours')")
        .await
        .expect("seed duration row");
    server
        .exec("UPDATE tc_typed_dur SET dur = INTERVAL '1 day' WHERE id = '1'")
        .await
        .expect("2 hours -> 1 day must pass");
    server
        .expect_error(
            "UPDATE tc_typed_dur SET dur = INTERVAL '2 hours' WHERE id = '1'",
            "23605",
        )
        .await;
}
