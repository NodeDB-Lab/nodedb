// SPDX-License-Identifier: BUSL-1.1

//! A SELECT alias that names a stored column, read under a tail.
//!
//! OFFSET, DISTINCT ON and a window move the SELECT list into a tail that
//! reads every stored column. The tail writes each entry's value under its
//! alias, which replaces the stored column of that name, as in PostgreSQL.
//! The stored value never takes the alias's place. Each case runs on a
//! strict and a schemaless collection.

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

/// The single cell of each row `sql` returns, sorted.
async fn sorted_cells(srv: &TestServer, sql: &str) -> Vec<String> {
    let mut cells: Vec<String> = rows(srv, sql)
        .await
        .into_iter()
        .map(|cells| {
            assert_eq!(cells.len(), 1, "{sql}: {cells:?}");
            cells[0].clone()
        })
        .collect();
    cells.sort();
    cells
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// `<name> (k, grp, qty)`: `k` is text, so a stored `k` never reads as a
/// number.
async fn seed(srv: &TestServer, name: &str, create: &str) {
    exec_all(
        srv,
        &[
            create,
            &format!("INSERT INTO {name} (k, grp, qty) VALUES ('i3', 'b', 30)"),
            &format!("INSERT INTO {name} (k, grp, qty) VALUES ('i1', 'a', 20)"),
            &format!("INSERT INTO {name} (k, grp, qty) VALUES ('i2', 'b', 10)"),
        ],
    )
    .await;
}

/// A strict and a schemaless collection holding the same rows.
async fn seed_both(srv: &TestServer) -> [&'static str; 2] {
    seed(
        srv,
        "cas_strict",
        "CREATE COLLECTION cas_strict (k TEXT PRIMARY KEY, grp TEXT, qty INT) \
         WITH (engine='document_strict')",
    )
    .await;
    seed(
        srv,
        "cas_free",
        "CREATE COLLECTION cas_free (k STRING NOT NULL PRIMARY KEY)",
    )
    .await;
    ["cas_strict", "cas_free"]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alias_under_offset_shows_its_own_value() {
    let srv = TestServer::start().await;
    for t in seed_both(&srv).await {
        // Without ORDER BY the OFFSET keeps any two rows. Each holds a sum.
        let offset = format!("SELECT qty + 1 AS k FROM {t} OFFSET 1");
        let kept = sorted_cells(&srv, &offset).await;
        assert_eq!(kept.len(), 2, "{offset}: {kept:?}");
        assert!(
            kept.iter()
                .all(|cell| ["11", "21", "31"].contains(&cell.as_str())),
            "{offset}: {kept:?}"
        );

        let ordered = format!("SELECT qty + 1 AS k FROM {t} ORDER BY k OFFSET 1");
        assert_eq!(
            rows(&srv, &ordered).await,
            vec![row(&["21"]), row(&["31"])],
            "{ordered}"
        );

        let filtered = format!("SELECT qty + 1 AS k FROM {t} WHERE qty > 15 ORDER BY k OFFSET 1");
        assert_eq!(
            rows(&srv, &filtered).await,
            vec![row(&["31"])],
            "{filtered}"
        );

        let cte = format!(
            "WITH c AS (SELECT qty + 1 AS k FROM {t} ORDER BY qty OFFSET 1) \
             SELECT k FROM c ORDER BY k"
        );
        assert_eq!(
            rows(&srv, &cte).await,
            vec![row(&["21"]), row(&["31"])],
            "{cte}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_window_alias_shows_its_own_value() {
    let srv = TestServer::start().await;
    for t in seed_both(&srv).await {
        // The window orders by the stored `k` and writes under the alias.
        let window = format!("SELECT row_number() OVER (ORDER BY k) AS k FROM {t} OFFSET 0");
        assert_eq!(
            sorted_cells(&srv, &window).await,
            ["1", "2", "3"],
            "{window}"
        );
        let paired =
            format!("SELECT qty, row_number() OVER (ORDER BY k) AS k FROM {t} ORDER BY qty");
        assert_eq!(
            rows(&srv, &paired).await,
            vec![row(&["10", "2"]), row(&["20", "1"]), row(&["30", "3"])],
            "{paired}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_distinct_on_alias_shows_its_own_value() {
    let srv = TestServer::start().await;
    for t in seed_both(&srv).await {
        let distinct =
            format!("SELECT DISTINCT ON (grp) grp, qty + 1 AS k FROM {t} ORDER BY grp, qty DESC");
        assert_eq!(
            rows(&srv, &distinct).await,
            vec![row(&["a", "21"]), row(&["b", "31"])],
            "{distinct}"
        );
        // The window value reaches the kept row.
        let ranked = format!(
            "SELECT DISTINCT ON (grp) grp, row_number() OVER (ORDER BY qty) AS k FROM {t} \
             ORDER BY grp, qty DESC"
        );
        assert_eq!(
            rows(&srv, &ranked).await,
            vec![row(&["a", "2"]), row(&["b", "3"])],
            "{ranked}"
        );
    }
}
