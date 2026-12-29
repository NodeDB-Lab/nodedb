// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying scalar subqueries in `SELECT` and `HAVING` alongside
//! `LATERAL` joins across engines.

use crate::harness::TestServer;

/// The LIMIT and non-equality shapes loop over a document collection. Any
/// other engine inside such a LATERAL is refused.
const ENGINES: [&str; 2] = ["document_strict", "document_schemaless"];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lateral_join_supports_select_and_having_scalar_subqueries() {
    let server = TestServer::start().await;

    for engine in ENGINES {
        let tbl = format!("lat_sc_{engine}");
        server
            .exec(&format!(
                "CREATE COLLECTION {tbl} (id INT PRIMARY KEY, k TEXT, n INT) \
                 WITH (engine = '{engine}')"
            ))
            .await
            .expect("create");
        server
            .exec(&format!(
                "INSERT INTO {tbl} (id, k, n) VALUES \
                 (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)"
            ))
            .await
            .expect("insert");

        // Top-K LATERAL + ungrouped SELECT scalar subquery.
        let ungrouped = server
            .query_rows(&format!(
                "SELECT x.id, l.v, (SELECT count(*) FROM {tbl}) AS cnt \
                 FROM {tbl} x, \
                 LATERAL (SELECT y.n AS v FROM {tbl} y WHERE y.id = x.id ORDER BY y.n DESC LIMIT 1) l \
                 ORDER BY x.id"
            ))
            .await
            .expect("lateral + select scalar");
        assert_eq!(
            ungrouped,
            vec![
                vec!["1", "10", "3"],
                vec!["2", "20", "3"],
                vec!["3", "5", "3"],
            ],
            "{engine} lateral + select scalar"
        );

        // Non-equi LateralLoop + correlated SELECT scalar subquery.
        let correlated = server
            .query_rows(&format!(
                "SELECT x.id, l.v, (SELECT sum(z.n) FROM {tbl} z WHERE z.k = x.k) AS ksum \
                 FROM {tbl} x, \
                 LATERAL (SELECT y.n AS v FROM {tbl} y WHERE y.n = x.n AND y.id >= x.id) l \
                 ORDER BY x.id"
            ))
            .await
            .expect("lateral + correlated select scalar");
        assert_eq!(
            correlated,
            vec![
                vec!["1", "10", "30"],
                vec!["2", "20", "30"],
                vec!["3", "5", "5"],
            ],
            "{engine} lateral + correlated select scalar"
        );

        // Grouped LATERAL + HAVING scalar subquery.
        let grouped_having = server
            .query_rows(&format!(
                "SELECT x.k, sum(l.v) \
                 FROM {tbl} x, LATERAL (SELECT y.n AS v FROM {tbl} y WHERE y.id = x.id) l \
                 GROUP BY x.k \
                 HAVING sum(l.v) > (SELECT min(n) FROM {tbl}) \
                 ORDER BY x.k"
            ))
            .await
            .expect("lateral + having scalar");
        assert_eq!(
            grouped_having,
            vec![vec!["a", "30"]],
            "{engine} lateral + having scalar"
        );

        // Grouped LATERAL + both SELECT and HAVING scalar subqueries.
        let grouped_both = server
            .query_rows(&format!(
                "SELECT x.k, sum(l.v), (SELECT count(*) FROM {tbl}) AS cnt \
                 FROM {tbl} x, \
                 LATERAL (SELECT y.n AS v FROM {tbl} y WHERE y.id = x.id ORDER BY y.n DESC LIMIT 2) l \
                 GROUP BY x.k \
                 HAVING sum(l.v) > (SELECT min(n) FROM {tbl}) \
                 ORDER BY x.k"
            ))
            .await
            .expect("lateral + select + having scalar");
        assert_eq!(
            grouped_both,
            vec![vec!["a", "30", "3"]],
            "{engine} lateral + select + having scalar"
        );
    }
}
