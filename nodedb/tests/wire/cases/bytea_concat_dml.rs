// SPDX-License-Identifier: BUSL-1.1

//! `BYTEA || BYTEA` (including `bytea || E'\\x...'` untyped hex literals)
//! concatenates raw bytes across SELECT and DML (`UPDATE` autocommit and
//! transactional) on all four engines instead of JSON-stringifying bytes.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bytea_concat_preserves_raw_bytes_across_engines_and_select() {
    let srv = TestServer::start().await;

    let sel = srv
        .query_rows(
            "SELECT E'\\\\xdeadbeef'::bytea || E'\\\\x01', E'\\\\x01' || E'\\\\xdead'::bytea",
        )
        .await
        .expect("select bytea concat");
    assert_eq!(sel, [["\\xdeadbeef01", "\\x01dead"]]);

    for (prefix, engine) in [
        ("bc_st", "document_strict"),
        ("bc_sl", "document_schemaless"),
        ("bc_col", "columnar"),
        ("bc_kv", "kv"),
    ] {
        srv.exec(&format!(
            "CREATE COLLECTION {prefix} (id TEXT PRIMARY KEY, bin BYTEA) WITH (engine='{engine}')"
        ))
        .await
        .expect("create collection");
        srv.exec(&format!(
            "INSERT INTO {prefix} (id, bin) VALUES ('a', E'\\\\xdeadbeef'), ('t', E'\\\\x00ff')"
        ))
        .await
        .expect("seed bytea rows");

        // Autocommit UPDATE with chained untyped hex literals.
        srv.exec(&format!(
            "UPDATE {prefix} SET bin = bin || E'\\\\x01' || E'\\\\x02' WHERE id = 'a'"
        ))
        .await
        .expect("autocommit bytea concat update");

        // Transactional UPDATE.
        srv.exec("BEGIN").await.expect("begin");
        srv.exec(&format!(
            "UPDATE {prefix} SET bin = E'\\\\xaa' || bin WHERE id = 't'"
        ))
        .await
        .expect("txn bytea concat update");
        srv.exec("COMMIT").await.expect("commit");

        let rows = srv
            .query_rows(&format!("SELECT id, bin FROM {prefix} ORDER BY id"))
            .await
            .expect("read back bytea rows");
        assert_eq!(
            rows,
            [["a", "\\xdeadbeef0102"], ["t", "\\xaa00ff"]],
            "engine {engine}"
        );
    }
}
