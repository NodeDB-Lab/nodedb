// SPDX-License-Identifier: BUSL-1.1

//! Canonical key identity for window `PARTITION BY`, value-generating
//! `WITH RECURSIVE ... UNION`, and `FACET_COUNTS` (scan and index paths).

use crate::harness::TestServer;

async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

fn facet_counts_sorted(json: &serde_json::Value, field: &str) -> Vec<u64> {
    let mut counts: Vec<u64> = json
        .get(field)
        .and_then(|v| v.as_array())
        .unwrap_or_else(|| panic!("missing facet field '{field}' in {json}"))
        .iter()
        .map(|item| {
            item.get("count")
                .and_then(|v| v.as_u64())
                .unwrap_or_else(|| panic!("missing count in {item}"))
        })
        .collect();
    counts.sort_unstable();
    counts
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn window_partition_by_groups_equal_decimal_and_float_values() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "columnar"] {
        let t = format!("win_part_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (id INT PRIMARY KEY, k DECIMAL, f FLOAT8, v INT) \
                 WITH (engine='{engine}')"
            ),
            format!(
                "INSERT INTO {t} (id, k, f, v) VALUES \
                 (1, 1.0, -0.0, 10), \
                 (2, 1.00, 0.0, 20), \
                 (3, -0.00, 1.5, 30), \
                 (4, 0.00, 1.5, 40)"
            ),
        ] {
            srv.exec(&sql).await.expect(&sql);
        }

        assert_eq!(
            rows(
                &srv,
                &format!("SELECT id, SUM(v) OVER (PARTITION BY k) FROM {t} ORDER BY id"),
            )
            .await,
            ["1|30", "2|30", "3|70", "4|70"],
            "{engine}: DECIMAL PARTITION BY"
        );

        assert_eq!(
            rows(
                &srv,
                &format!("SELECT id, SUM(v) OVER (PARTITION BY f) FROM {t} ORDER BY id"),
            )
            .await,
            ["1|30", "2|30", "3|70", "4|70"],
            "{engine}: FLOAT8 PARTITION BY (-0.0 vs 0.0)"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn recursive_cte_union_deduplicates_signed_zero_and_equal_numbers() {
    let srv = TestServer::start().await;

    let neg_zero = srv
        .query_text("WITH RECURSIVE r(x) AS (SELECT 0.0 UNION SELECT -x FROM r) SELECT x FROM r")
        .await
        .expect("recursive signed zero");
    assert_eq!(
        neg_zero.len(),
        1,
        "expected 1 row for 0.0/-0.0: {neg_zero:?}"
    );

    let int_float = srv
        .query_text("WITH RECURSIVE r(x) AS (SELECT 1 UNION SELECT x + 0.0 FROM r) SELECT x FROM r")
        .await
        .expect("recursive int vs float");
    assert_eq!(
        int_float.len(),
        1,
        "expected 1 row for 1 and 1.0: {int_float:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn facet_counts_group_signed_zero_and_equal_decimals_with_and_without_index() {
    let srv = TestServer::start().await;

    for sql in [
        "CREATE COLLECTION fct_canon (id INT PRIMARY KEY, d DECIMAL, f FLOAT8) \
         WITH (engine='document_strict')",
        "INSERT INTO fct_canon (id, d, f) VALUES \
         (1, 1.0, -0.0), \
         (2, 1.00, 0.0), \
         (3, 1.000, -0.0), \
         (4, -0.00, 1.5), \
         (5, 0.00, 1.5)",
    ] {
        srv.exec(sql).await.expect(sql);
    }

    let query = "SELECT FACET_COUNTS(collection => 'fct_canon', fields => ['d', 'f'])";
    let unindexed_raw = srv.query_rows(query).await.expect("unindexed facet");
    let unindexed: serde_json::Value =
        serde_json::from_str(&unindexed_raw[0][0]).expect("parse unindexed facet JSON");
    assert_eq!(facet_counts_sorted(&unindexed, "d"), vec![2, 3]);
    assert_eq!(facet_counts_sorted(&unindexed, "f"), vec![2, 3]);

    srv.exec("CREATE INDEX idx_fct_canon_d ON fct_canon (d)")
        .await
        .expect("index d");
    srv.exec("CREATE INDEX idx_fct_canon_f ON fct_canon (f)")
        .await
        .expect("index f");

    let indexed_raw = srv.query_rows(query).await.expect("indexed facet");
    let indexed: serde_json::Value =
        serde_json::from_str(&indexed_raw[0][0]).expect("parse indexed facet JSON");
    assert_eq!(facet_counts_sorted(&indexed, "d"), vec![2, 3]);
    assert_eq!(facet_counts_sorted(&indexed, "f"), vec![2, 3]);
}
