// SPDX-License-Identifier: BUSL-1.1

//! Equality joins match rows as a WHERE `=` compares them.
//!
//! Schemaless fields carry no plan-time type, so the runtime comparison
//! decides. Text that reads as a number equals that number: `'5' = 5` and
//! `'5.0' = 5`. Two strings compare as text: `'5' <> '5.0'`. A pair of kinds
//! with no order, such as a number and a bool, is UNKNOWN: `NOT IN` drops the
//! row, as a NULL in the set does.
//!
//! Each case runs on one core and on four, where the rows of one join spread
//! over cores and partitions.

use crate::harness::TestServer;

async fn exec_all(srv: &TestServer, statements: &[&str]) {
    for sql in statements {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

async fn rows(srv: &TestServer, sql: &str) -> Vec<Vec<String>> {
    srv.query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The first column of every row `sql` returns.
async fn ids(srv: &TestServer, sql: &str) -> Vec<String> {
    rows(srv, sql)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// `jm_l` holds `'5'`, `5`, `5.0`, `'5.0'` and `'abc'`. The other
/// collections are the sets the cases join against.
async fn seeded(srv: &TestServer) {
    exec_all(
        srv,
        &[
            "CREATE COLLECTION jm_l WITH (engine='document_schemaless')",
            "INSERT INTO jm_l { id: 'l1', k: '5' }",
            "INSERT INTO jm_l { id: 'l2', k: 5 }",
            "INSERT INTO jm_l { id: 'l3', k: 5.0 }",
            "INSERT INTO jm_l { id: 'l4', k: '5.0' }",
            "INSERT INTO jm_l { id: 'l5', k: 'abc' }",
            "CREATE COLLECTION jm_r WITH (engine='document_schemaless')",
            "INSERT INTO jm_r { id: 'r1', k: '5' }",
            "INSERT INTO jm_r { id: 'r2', k: 5 }",
            "INSERT INTO jm_r { id: 'r3', k: 'abc' }",
            "CREATE COLLECTION jm_set WITH (engine='document_schemaless')",
            "INSERT INTO jm_set { id: 's1', k: '5.0' }",
            "CREATE COLLECTION jm_num WITH (engine='document_schemaless')",
            "INSERT INTO jm_num { id: 'n1', k: 7 }",
            "CREATE COLLECTION jm_bool WITH (engine='document_schemaless')",
            "INSERT INTO jm_bool { id: 'b1', k: true }",
        ],
    )
    .await;
}

async fn servers() -> Vec<TestServer> {
    vec![
        TestServer::start().await,
        TestServer::start_multicores(4).await,
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_inner_join_pairs_rows_by_where_equality() {
    for srv in servers().await {
        seeded(&srv).await;
        let sql = "SELECT jm_l.id, jm_r.id FROM jm_l JOIN jm_r ON jm_l.k = jm_r.k \
                   ORDER BY jm_l.id, jm_r.id";
        let pairs = |list: &[(&str, &str)]| -> Vec<Vec<String>> {
            list.iter()
                .map(|(l, r)| vec![l.to_string(), r.to_string()])
                .collect()
        };
        assert_eq!(
            rows(&srv, sql).await,
            pairs(&[
                ("l1", "r1"),
                ("l1", "r2"),
                ("l2", "r1"),
                ("l2", "r2"),
                ("l3", "r1"),
                ("l3", "r2"),
                ("l4", "r2"),
                ("l5", "r3"),
            ]),
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_and_exists_match_by_where_equality() {
    for srv in servers().await {
        seeded(&srv).await;
        let sql = "SELECT id FROM jm_l WHERE k IN (SELECT k FROM jm_set) ORDER BY id";
        assert_eq!(ids(&srv, sql).await, names(&["l2", "l3", "l4"]), "{sql}");
        let sql = "SELECT id FROM jm_l WHERE EXISTS \
                   (SELECT 1 FROM jm_set s WHERE s.k = jm_l.k) ORDER BY id";
        assert_eq!(ids(&srv, sql).await, names(&["l2", "l3", "l4"]), "{sql}");
        let sql = "SELECT id FROM jm_l WHERE NOT EXISTS \
                   (SELECT 1 FROM jm_set s WHERE s.k = jm_l.k) ORDER BY id";
        assert_eq!(ids(&srv, sql).await, names(&["l1", "l5"]), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn not_in_drops_a_row_an_incomparable_set_value_makes_unknown() {
    for srv in servers().await {
        seeded(&srv).await;
        let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_set) ORDER BY id";
        assert_eq!(ids(&srv, sql).await, names(&["l1", "l5"]), "{sql}");
        // `'abc' <> 7` has no order, so `'abc' NOT IN (7)` is UNKNOWN.
        let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_num) ORDER BY id";
        assert_eq!(
            ids(&srv, sql).await,
            names(&["l1", "l2", "l3", "l4"]),
            "{sql}"
        );
        // No value of `jm_l` compares with `true`.
        let sql = "SELECT id FROM jm_l WHERE k NOT IN (SELECT k FROM jm_bool) ORDER BY id";
        assert!(ids(&srv, sql).await.is_empty(), "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_from_matches_by_where_equality() {
    for srv in servers().await {
        exec_all(
            &srv,
            &[
                "CREATE COLLECTION jm_t WITH (engine='document_schemaless')",
                "INSERT INTO jm_t { id: 't1', k: 5, note: 'none' }",
                "INSERT INTO jm_t { id: 't2', k: 'abc', note: 'none' }",
                "INSERT INTO jm_t { id: 't3', k: '5.0', note: 'none' }",
                "CREATE COLLECTION jm_src WITH (engine='document_schemaless')",
                "INSERT INTO jm_src { id: 'x1', k: '5', v: 'hit' }",
                "UPDATE jm_t SET note = jm_src.v FROM jm_src WHERE jm_t.k = jm_src.k",
            ],
        )
        .await;
        let sql = "SELECT id FROM jm_t WHERE note = 'hit' ORDER BY id";
        assert_eq!(ids(&srv, sql).await, names(&["t1"]), "{sql}");
    }
}
