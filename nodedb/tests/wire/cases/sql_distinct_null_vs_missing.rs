// SPDX-License-Identifier: BUSL-1.1

//! `SELECT DISTINCT` treats a stored `NULL` and a missing field as the same
//! `NULL` value across outer joins and sparse engines.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn distinct_collapses_stored_null_and_missing_fields() {
    let server = TestServer::start().await;
    for engine in ["document_strict", "document_schemaless", "columnar", "kv"] {
        let t = format!("dn_t_{engine}");
        let u = format!("dn_u_{engine}");
        for sql in [
            format!("CREATE COLLECTION {t} (id INT PRIMARY KEY) WITH (engine='{engine}')"),
            format!("CREATE COLLECTION {u} (id INT PRIMARY KEY, s TEXT) WITH (engine='{engine}')"),
            format!("INSERT INTO {t} (id) VALUES (1), (2)"),
            format!("INSERT INTO {u} (id, s) VALUES (1, NULL)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }

        let distinct_join =
            format!("SELECT DISTINCT y.s FROM {t} x LEFT JOIN {u} y ON x.id = y.id");
        assert_eq!(
            server
                .query_text(&distinct_join)
                .await
                .expect(&distinct_join)
                .len(),
            1,
            "{distinct_join}"
        );

        let count_derived = format!(
            "SELECT count(*) FROM (SELECT DISTINCT y.s FROM {t} x LEFT JOIN {u} y ON x.id = y.id) d"
        );
        assert_eq!(
            server
                .query_text(&count_derived)
                .await
                .expect(&count_derived),
            vec!["1"],
            "{count_derived}"
        );
    }

    for engine in ["document_schemaless", "kv"] {
        let s = format!("dn_single_{engine}");
        for sql in [
            format!("CREATE COLLECTION {s} (id INT PRIMARY KEY, a INT) WITH (engine='{engine}')"),
            format!("INSERT INTO {s} (id, a) VALUES (1, NULL)"),
            format!("INSERT INTO {s} (id) VALUES (2)"),
        ] {
            server.exec(&sql).await.expect(&sql);
        }

        let single_distinct = format!("SELECT DISTINCT a FROM {s}");
        assert_eq!(
            server
                .query_text(&single_distinct)
                .await
                .expect(&single_distinct)
                .len(),
            1,
            "{single_distinct}"
        );
    }
}
