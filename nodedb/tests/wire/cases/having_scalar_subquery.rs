// SPDX-License-Identifier: BUSL-1.1

//! A scalar subquery in `HAVING` reads as its value for each group.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn having_reads_a_scalar_subquery_as_its_value() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION hss_r (id TEXT PRIMARY KEY, g TEXT, m INT) WITH (engine='document_strict')",
        "INSERT INTO hss_r (id, g, m) VALUES ('1', 'x', 1), ('2', 'y', 4)",
    ] {
        server.exec(sql).await.expect(sql);
    }
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("hss_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id TEXT PRIMARY KEY, g TEXT, n INT) WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, g, n) VALUES ('a', 'x', 1), ('b', 'y', 2), ('c', 'x', 3), ('d', 'z', 5)"
            ),
        ] {
            server.exec(&sql).await.expect(&sql);
        }
        let by_g = format!("(SELECT max(m) FROM hss_r WHERE hss_r.g = {t}.g)");
        for (having, expected) in [
            (
                "count(*) >= (SELECT count(*) FROM hss_r)".to_string(),
                vec!["x"],
            ),
            (
                "count(*) > (SELECT count(*) FROM hss_r) - 1".to_string(),
                vec!["x"],
            ),
            (
                "max(n) > (SELECT max(m) FROM hss_r) OR g = 'y'".to_string(),
                vec!["y", "z"],
            ),
            (format!("max(n) > {by_g}"), vec!["x"]),
            (format!("{by_g} IS NULL"), vec!["z"]),
            (
                "max(n) > (SELECT m FROM hss_r WHERE id = 'none')".to_string(),
                vec![],
            ),
        ] {
            let sql = format!("SELECT g FROM {t} GROUP BY g HAVING {having} ORDER BY g");
            assert_eq!(
                server.query_text(&sql).await.expect(&sql),
                expected,
                "{sql}"
            );
        }
    }
}
