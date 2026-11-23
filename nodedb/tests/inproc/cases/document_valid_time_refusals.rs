// SPDX-License-Identifier: BUSL-1.1

//! Document writes that cannot store a valid interval refuse it: a
//! collection that is not bitemporal, and a strict body field that names a
//! reserved tuple slot.

use nodedb_test_support::pgwire_harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collection_without_valid_time_refuses_the_columns() {
    let srv = TestServer::start().await;
    for engine in ["document_schemaless", "document_strict"] {
        let name = format!("vt_plain_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {name} (id STRING PRIMARY KEY, v STRING) \
             WITH (engine='{engine}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {name}: {e}"));
        srv.expect_error(
            &format!("INSERT INTO {name} (id, v, _ts_valid_from) VALUES ('r1', 'a', 5)"),
            "bitemporal",
        )
        .await;
        srv.exec(&format!("INSERT INTO {name} (id, v) VALUES ('r1', 'a')"))
            .await
            .unwrap_or_else(|e| panic!("{engine}: plain insert: {e}"));
        srv.expect_error(
            &format!("UPDATE {name} SET _ts_valid_until = 5 WHERE id = 'r1'"),
            "bitemporal",
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_body_naming_a_reserved_slot_is_refused() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION vt_reserved (id STRING PRIMARY KEY, v STRING) \
         WITH (engine='document_strict', bitemporal=true)",
    )
    .await
    .expect("create vt_reserved");
    for column in ["__valid_from_ms", "__valid_until_ms"] {
        srv.expect_error(
            &format!("INSERT INTO vt_reserved (id, v, {column}) VALUES ('r1', 'a', 5)"),
            column,
        )
        .await;
    }
    srv.exec("INSERT INTO vt_reserved (id, v) VALUES ('r1', 'a')")
        .await
        .expect("plain insert");
    srv.expect_error(
        "UPDATE vt_reserved SET __valid_until_ms = 5 WHERE id = 'r1'",
        "__valid_until_ms",
    )
    .await;
    srv.expect_error(
        "INSERT INTO vt_reserved (id, v, undeclared) VALUES ('r2', 'a', 5)",
        "undeclared",
    )
    .await;
}
