// SPDX-License-Identifier: BUSL-1.1

//! Co-resident predicate `UPDATE` moving a `DECIMAL(10,2)` materialized-sum
//! join key via a rounding expression (`1.05 * 1.1 -> 1.16`, `1.00 * 1.5 ->
//! 1.50`): the Data-Plane coverage check coerces post-images to the declared
//! column type so it agrees with the Control-Plane resolution instead of
//! looping on `40001`.

use nodedb_types::CollectionKey;
use nodedb_types::id::DatabaseId;

use crate::harness::TestServer;

fn coresident_pair(prefix: &str) -> (String, String) {
    let target = format!("{prefix}_tgt");
    let tv = CollectionKey::from_bare(DatabaseId::DEFAULT, &target).vshard();
    let source = (0..10_000)
        .map(|i| format!("{prefix}_src_{i}"))
        .find(|cand| CollectionKey::from_bare(DatabaseId::DEFAULT, cand).vshard() == tv)
        .expect("find co-resident source collection");
    (target, source)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn co_resident_predicate_update_moves_rounded_decimal_join_key() {
    let srv = TestServer::start().await;

    for (engine, prefix) in [
        ("document_strict", "ms_cr_dec_st"),
        ("document_schemaless", "ms_cr_dec_sl"),
    ] {
        let (tgt, src) = coresident_pair(prefix);
        for sql in [
            format!(
                "CREATE COLLECTION {tgt} (k DECIMAL(10,2) PRIMARY KEY) WITH (engine='{engine}')"
            ),
            format!(
                "CREATE COLLECTION {src} (id INT PRIMARY KEY, k DECIMAL(10,2), amt DECIMAL(10,2)) \
                 WITH (engine='{engine}')"
            ),
            format!(
                "ALTER COLLECTION {tgt} ADD COLUMN balance DECIMAL(10,2) \
                 MATERIALIZED_SUM SOURCE {src} ON {src}.k = {tgt}.k VALUE {src}.amt"
            ),
            format!("INSERT INTO {tgt} (k) VALUES (1.00), (1.05), (1.16), (1.50)"),
            format!("INSERT INTO {src} (id, k, amt) VALUES (1, 1.05, 10.00)"),
        ] {
            srv.exec(&sql).await.expect(&sql);
        }

        // 1.05 * 1.1 = 1.155 -> rounds to 1.16 under DECIMAL(10,2).
        srv.exec(&format!("UPDATE {src} SET k = k * 1.1 WHERE amt > 0"))
            .await
            .expect("rounded decimal join move must commit");
        assert_eq!(
            srv.query_rows(&format!(
                "SELECT k, COALESCE(balance, 0.00) FROM {tgt} ORDER BY k"
            ))
            .await
            .expect("balances after 1.05 -> 1.16"),
            vec![
                vec!["1.00", "0.00"],
                vec!["1.05", "0.00"],
                vec!["1.16", "10.00"],
                vec!["1.50", "0.00"],
            ],
            "{engine}: 1.05 -> 1.16"
        );

        // 1.00 * 1.5 = 1.500 -> canonicalizes and rounds to 1.50.
        srv.exec(&format!("UPDATE {src} SET k = 1.00 WHERE id = 1"))
            .await
            .expect("reset k to 1.00");
        srv.exec(&format!("UPDATE {src} SET k = k * 1.5 WHERE amt > 0"))
            .await
            .expect("scaled decimal join move must commit");
        assert_eq!(
            srv.query_rows(&format!(
                "SELECT k, COALESCE(balance, 0.00) FROM {tgt} ORDER BY k"
            ))
            .await
            .expect("balances after 1.00 -> 1.50"),
            vec![
                vec!["1.00", "0.00"],
                vec!["1.05", "0.00"],
                vec!["1.16", "0.00"],
                vec!["1.50", "10.00"],
            ],
            "{engine}: 1.00 -> 1.50"
        );
    }
}
