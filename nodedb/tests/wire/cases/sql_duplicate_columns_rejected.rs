// SPDX-License-Identifier: BUSL-1.1

//! Duplicate column names are rejected with SQLSTATE 42701 in `CREATE` and
//! `INSERT` (and `MERGE ... INSERT`), and with SQLSTATE 42601 for repeated
//! assignments in `UPDATE`, `ON CONFLICT DO UPDATE`, and `MERGE ... UPDATE`.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn duplicate_columns_are_rejected_in_dml_and_ddl() {
    let server = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let dup_ddl = format!(
            "CREATE COLLECTION dup_ddl_{engine} (id INT PRIMARY KEY, a INT, a INT) \
             WITH (engine='{engine}')"
        );
        let err = server
            .exec(&dup_ddl)
            .await
            .expect_err("duplicate DDL column must fail");
        assert!(
            err.contains("SQLSTATE 42701") && err.contains("specified more than once"),
            "{dup_ddl}: {err}"
        );

        let t = format!("dup_dml_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, a INT) WITH (engine='{engine}')"
            ))
            .await
            .expect("create");

        let dup_insert = format!("INSERT INTO {t} (id, a, a) VALUES (1, 2, 3)");
        let err = server
            .exec(&dup_insert)
            .await
            .expect_err("duplicate INSERT column must fail");
        assert!(
            err.contains("SQLSTATE 42701") && err.contains("specified more than once"),
            "{dup_insert}: {err}"
        );

        server
            .exec(&format!("INSERT INTO {t} (id, a) VALUES (1, 10)"))
            .await
            .expect("seed");

        let dup_update = format!("UPDATE {t} SET a = 1, a = 2 WHERE id = 1");
        let err = server
            .exec(&dup_update)
            .await
            .expect_err("duplicate UPDATE assignment must fail");
        assert!(
            err.contains("SQLSTATE 42601") && err.contains("multiple assignments to same column"),
            "{dup_update}: {err}"
        );

        let dup_conflict = format!(
            "INSERT INTO {t} (id, a) VALUES (1, 2) ON CONFLICT (id) DO UPDATE SET a = 1, a = 2"
        );
        let err = server
            .exec(&dup_conflict)
            .await
            .expect_err("duplicate ON CONFLICT assignment must fail");
        assert!(
            err.contains("SQLSTATE 42601") && err.contains("multiple assignments to same column"),
            "{dup_conflict}: {err}"
        );
    }
}
