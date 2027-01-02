// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring unsupported FROM table factors return typed errors.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unnest_and_unknown_tvf_return_feature_not_supported() {
    let srv = TestServer::start().await;

    let unnest_err = srv
        .exec("SELECT * FROM UNNEST(ARRAY[1, 2, 3]) AS u(x)")
        .await
        .expect_err("UNNEST in FROM must be refused");
    assert!(
        unnest_err.contains("SQLSTATE 0A000"),
        "expected SQLSTATE 0A000 for UNNEST, got: {unnest_err}"
    );

    let tvf_err = srv
        .exec("SELECT * FROM generate_series(1, 3) AS g(x)")
        .await
        .expect_err("unknown table-valued function must be refused");
    assert!(
        tvf_err.contains("SQLSTATE 0A000"),
        "expected SQLSTATE 0A000 for TVF, got: {tvf_err}"
    );

    let unaliased_err = srv
        .exec("SELECT * FROM (SELECT 1)")
        .await
        .expect_err("unaliased derived subquery must be refused");
    assert!(
        unaliased_err.contains("alias"),
        "expected alias error for unaliased subquery, got: {unaliased_err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nested_joins_execute_across_engines_and_refuse_alias() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("nj_t_{engine}");
        let u = format!("nj_u_{engine}");
        srv.exec(&format!(
            "CREATE COLLECTION {t} (id INT PRIMARY KEY, ref_id INT, label TEXT) WITH (engine='{engine}')"
        ))
        .await
        .expect("create t");
        srv.exec(&format!(
            "CREATE COLLECTION {u} (id INT PRIMARY KEY, z_id INT, tag TEXT) WITH (engine='{engine}')"
        ))
        .await
        .expect("create u");
        srv.exec(&format!(
            "INSERT INTO {t} (id, ref_id, label) VALUES (1, 10, 't1'), (2, 20, 't2'), (3, 99, 't3')"
        ))
        .await
        .expect("insert t");
        srv.exec(&format!(
            "INSERT INTO {u} (id, z_id, tag) VALUES (10, 2, 'u10'), (20, 99, 'u20')"
        ))
        .await
        .expect("insert u");

        let inner = srv
            .query_text_joined(&format!(
                "SELECT x.id, y.tag, z.label \
                 FROM {t} x JOIN ({u} y JOIN {t} z ON y.z_id = z.id) ON x.ref_id = y.id \
                 ORDER BY x.id"
            ))
            .await
            .unwrap_or_else(|e| panic!("inner nested join failed for {engine}: {e}"));
        assert_eq!(inner, vec!["1\tu10\tt2"], "engine={engine} inner");

        let left = srv
            .query_text_joined(&format!(
                "SELECT x.id, y.tag, z.label \
                 FROM {t} x LEFT JOIN ({u} y JOIN {t} z ON y.z_id = z.id) ON x.ref_id = y.id \
                 ORDER BY x.id"
            ))
            .await
            .unwrap_or_else(|e| panic!("left nested join failed for {engine}: {e}"));
        assert_eq!(
            left,
            vec!["1\tu10\tt2", "2\t\t", "3\t\t"],
            "engine={engine} left"
        );

        let aliased_err = srv
            .exec(&format!(
                "SELECT x.id FROM {t} x JOIN ({u} y JOIN {t} z ON y.z_id = z.id) AS j ON x.ref_id = j.id"
            ))
            .await
            .expect_err("aliased nested join must be refused");
        assert!(
            aliased_err.contains("SQLSTATE 0A000"),
            "engine={engine} expected SQLSTATE 0A000 for aliased nested join, got: {aliased_err}"
        );
    }
}
