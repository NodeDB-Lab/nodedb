// SPDX-License-Identifier: BUSL-1.1

//! Equal numeric primary keys (`1`, `1.0`, `1.00`, `-0.00`/`0`) share one
//! canonical key text across INSERT, point reads, UPDATE, DELETE, ON CONFLICT,
//! MERGE, INSERT ... SELECT, materialized sum joins, KV keys, and RESP.

use crate::harness::TestServer;
use crate::harness::resp_client::Reply;

async fn rows(server: &TestServer, sql: &str) -> Vec<String> {
    server
        .query_rows(sql)
        .await
        .expect(sql)
        .into_iter()
        .map(|row| row.join("|"))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn equal_decimal_primary_keys_share_one_row_across_dml_paths() {
    let srv = TestServer::start().await;

    for engine in ["document_strict", "document_schemaless", "columnar"] {
        let t = format!("dec_pk_{engine}");
        for sql in [
            format!(
                "CREATE COLLECTION {t} (k DECIMAL(10,2) PRIMARY KEY, v INT) \
                 WITH (engine='{engine}')"
            ),
            format!("INSERT INTO {t} (k, v) VALUES (1, 10)"),
        ] {
            srv.exec(&sql).await.expect(&sql);
        }

        // Duplicate numeric spellings are rejected.
        for dup in [
            format!("INSERT INTO {t} (k, v) VALUES (1.00, 20)"),
            format!("INSERT INTO {t} (k, v) VALUES ('1.00', 20)"),
            format!("INSERT INTO {t} (k, v) VALUES (1.004, 20)"),
        ] {
            srv.expect_error(&dup, "23505").await;
        }

        // Zero and negative zero share one key.
        srv.exec(&format!("INSERT INTO {t} (k, v) VALUES (0, 5)"))
            .await
            .expect("insert 0");
        srv.expect_error(
            &format!("INSERT INTO {t} (k, v) VALUES (-0.00, 6)"),
            "23505",
        )
        .await;

        // Point reads with any equal spelling find row 1; 1.004 misses.
        for pred in ["1", "1.0", "1.00", "'1.00'"] {
            let sql = format!("SELECT v FROM {t} WHERE k = {pred}");
            assert_eq!(rows(&srv, &sql).await, ["10"], "{engine}: {sql}");
        }
        assert!(
            rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1.004"))
                .await
                .is_empty(),
            "{engine}: 1.004 must not match 1.00"
        );

        // UPDATE and ON CONFLICT hit the existing row.
        srv.exec(&format!("UPDATE {t} SET v = 25 WHERE k = 1.0"))
            .await
            .expect("update 1.0");
        assert_eq!(
            rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1")).await,
            ["25"],
            "{engine}: update via 1.0"
        );
        srv.exec(&format!(
            "INSERT INTO {t} (k, v) VALUES (1.000, 30) \
             ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"
        ))
        .await
        .expect("on conflict do update");
        assert_eq!(
            rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1.00")).await,
            ["30"],
            "{engine}: on conflict do update via 1.000"
        );
        srv.exec(&format!(
            "INSERT INTO {t} (k, v) VALUES (1.00, 99) ON CONFLICT (k) DO NOTHING"
        ))
        .await
        .expect("on conflict do nothing");
        assert_eq!(
            rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1")).await,
            ["30"],
            "{engine}: on conflict do nothing"
        );

        // INSERT ... SELECT and MERGE on document engines bind canonical keys.
        if engine != "columnar" {
            let src = format!("dec_src_{engine}");
            for sql in [
                format!(
                    "CREATE COLLECTION {src} (id INT PRIMARY KEY, k DECIMAL(10,2), v INT) \
                     WITH (engine='{engine}')"
                ),
                format!("INSERT INTO {src} (id, k, v) VALUES (1, 1.00, 40)"),
            ] {
                srv.exec(&sql).await.expect(&sql);
            }
            srv.expect_error(
                &format!("INSERT INTO {t} (k, v) SELECT k, v FROM {src}"),
                "23505",
            )
            .await;

            srv.exec(&format!("DELETE FROM {src} WHERE id = 1"))
                .await
                .expect("clear src");
            srv.exec(&format!(
                "INSERT INTO {src} (id, k, v) VALUES (2, 2.00, 40)"
            ))
            .await
            .expect("seed src 2.00");
            srv.exec(&format!("INSERT INTO {t} (k, v) SELECT k, v FROM {src}"))
                .await
                .expect("insert select 2.00");
            assert_eq!(
                rows(&srv, &format!("SELECT v FROM {t} WHERE k = 2")).await,
                ["40"],
                "{engine}: insert select findable by 2"
            );

            srv.exec(&format!(
                "INSERT INTO {src} (id, k, v) VALUES (1, 1, 55), (3, 3.00, 66)"
            ))
            .await
            .expect("seed merge src");
            srv.exec(&format!(
                "MERGE INTO {t} USING {src} ON {t}.k = {src}.k \
                 WHEN MATCHED THEN UPDATE SET v = {src}.v \
                 WHEN NOT MATCHED THEN INSERT (k, v) VALUES ({src}.k, {src}.v)"
            ))
            .await
            .expect("merge decimal pk");
            assert_eq!(
                rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1.00")).await,
                ["55"],
                "{engine}: merge updated row 1"
            );
            assert_eq!(
                rows(&srv, &format!("SELECT v FROM {t} WHERE k = 3")).await,
                ["66"],
                "{engine}: merge inserted 3.00 findable by 3"
            );
        }

        // DELETE via 1.00 removes the row inserted as 1.
        srv.exec(&format!("DELETE FROM {t} WHERE k = 1.00"))
            .await
            .expect("delete 1.00");
        assert!(
            rows(&srv, &format!("SELECT v FROM {t} WHERE k = 1"))
                .await
                .is_empty(),
            "{engine}: delete via 1.00"
        );
    }

    // Unscaled DECIMAL primary key on columnar normalizes scale and -0.00.
    for sql in [
        "CREATE COLLECTION dec_pk_unscaled_col (k DECIMAL PRIMARY KEY, v INT) WITH (engine='columnar')",
        "INSERT INTO dec_pk_unscaled_col (k, v) VALUES (1, 10)",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    srv.expect_error(
        "INSERT INTO dec_pk_unscaled_col (k, v) VALUES (1.00, 20)",
        "23505",
    )
    .await;
    assert_eq!(
        rows(&srv, "SELECT v FROM dec_pk_unscaled_col WHERE k = 1.00").await,
        ["10"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sum_join_matches_equal_decimal_primary_keys() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION dec_ms_tgt (k DECIMAL(10,2) PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO dec_ms_tgt (k, name) VALUES (1, 'one')",
        "CREATE COLLECTION dec_ms_src (id INT PRIMARY KEY, acct DECIMAL(10,2), amt DECIMAL(10,2)) \
         WITH (engine='document_strict')",
        "ALTER COLLECTION dec_ms_tgt ADD COLUMN total DECIMAL(10,2) \
         MATERIALIZED_SUM SOURCE dec_ms_src ON dec_ms_src.acct = dec_ms_tgt.k \
         VALUE dec_ms_src.amt",
        "INSERT INTO dec_ms_src (id, acct, amt) VALUES (1, 1.00, 12.50), (2, 1, 7.50)",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    assert_eq!(
        rows(&srv, "SELECT total FROM dec_ms_tgt WHERE k = 1.0").await,
        ["20.00"]
    );
    srv.exec("UPDATE dec_ms_src SET amt = 10.00 WHERE id = 1")
        .await
        .expect("update sum source");
    assert_eq!(
        rows(&srv, "SELECT total FROM dec_ms_tgt WHERE k = 1").await,
        ["17.50"]
    );
    srv.exec("DELETE FROM dec_ms_src WHERE id = 2")
        .await
        .expect("delete sum source");
    assert_eq!(
        rows(&srv, "SELECT total FROM dec_ms_tgt WHERE k = 1.00").await,
        ["10.00"]
    );

    // Mixed-scale DECIMAL keys across target, source, VERIFY_BALANCE,
    // BALANCE_AS_OF, and TEMPORAL_LOOKUP share one canonical key.
    for sql in [
        "CREATE COLLECTION dec_ms_mix_tgt (k DECIMAL PRIMARY KEY, name TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO dec_ms_mix_tgt (k, name) VALUES (1, 'one')",
        "CREATE COLLECTION dec_ms_mix_src (id INT PRIMARY KEY, acct DECIMAL, amt DECIMAL(10,2)) \
         WITH (engine='document_strict')",
        "ALTER COLLECTION dec_ms_mix_tgt ADD COLUMN total DECIMAL(10,2) \
         MATERIALIZED_SUM SOURCE dec_ms_mix_src ON dec_ms_mix_src.acct = dec_ms_mix_tgt.k \
         VALUE dec_ms_mix_src.amt",
        "INSERT INTO dec_ms_mix_src (id, acct, amt) VALUES (1, 1.00, 12.50), (2, 1.0, 7.50)",
    ] {
        srv.exec(sql).await.expect(sql);
    }

    let verify_raw = srv
        .query_text("SELECT VERIFY_BALANCE('dec_ms_mix_tgt', 'total')")
        .await
        .expect("VERIFY_BALANCE mixed decimal scale");
    let verify_json: serde_json::Value =
        serde_json::from_str(&verify_raw[0]).expect("parse VERIFY_BALANCE JSON");
    assert_eq!(
        verify_json["valid"],
        serde_json::json!(true),
        "{verify_json}"
    );
    assert_eq!(
        verify_json["discrepancies"],
        serde_json::json!(0),
        "{verify_json}"
    );
    assert_eq!(
        verify_json["rows_checked"],
        serde_json::json!(1),
        "{verify_json}"
    );

    for key_spelling in ["1", "1.0", "1.00"] {
        let bal_raw = srv
            .query_text(&format!(
                "SELECT BALANCE_AS_OF('dec_ms_mix_tgt', '{key_spelling}', 'total', '4102444800')"
            ))
            .await
            .expect("BALANCE_AS_OF mixed decimal scale");
        let parsed: rust_decimal::Decimal = bal_raw[0]
            .parse()
            .unwrap_or_else(|e| panic!("parse balance '{}': {e}", bal_raw[0]));
        assert_eq!(
            parsed,
            rust_decimal::Decimal::from_str_exact("20.00").unwrap(),
            "key spelling '{key_spelling}'"
        );
    }

    for sql in [
        "CREATE COLLECTION tl_dec_mix (id INT PRIMARY KEY, k DECIMAL, eff TEXT, label TEXT) \
         WITH (engine='document_strict')",
        "INSERT INTO tl_dec_mix (id, k, eff, label) VALUES \
         (1, 1, '2025-01-01', 'old'), \
         (2, 1.0, '2026-01-01', 'latest')",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    let tl_raw = srv
        .query_text("SELECT TEMPORAL_LOOKUP('tl_dec_mix', '1.00', '2026-12-31', 'k', 'eff')")
        .await
        .expect("TEMPORAL_LOOKUP mixed decimal scale");
    let tl_json: serde_json::Value =
        serde_json::from_str(&tl_raw[0]).expect("parse TEMPORAL_LOOKUP JSON");
    assert_eq!(tl_json["label"], serde_json::json!("latest"), "{tl_json}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_and_resp_numeric_keys_share_one_canonical_key() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION kv_num_pk (k BIGINT PRIMARY KEY, v TEXT) WITH (engine='kv')",
        "INSERT INTO kv_num_pk (k, v) VALUES (1, 'one')",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    srv.expect_error("INSERT INTO kv_num_pk (k, v) VALUES (1.00, 'dup')", "23505")
        .await;
    assert_eq!(
        rows(&srv, "SELECT v FROM kv_num_pk WHERE k = 1.00").await,
        ["one"]
    );
    srv.exec("UPDATE kv_num_pk SET v = 'two' WHERE k = 1.0")
        .await
        .expect("kv update 1.0");
    srv.exec(
        "INSERT INTO kv_num_pk (k, v) VALUES (1.000, 'three') \
         ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v",
    )
    .await
    .expect("kv on conflict 1.000");

    let mut resp = srv.resp_session("kv_num_user", "kv_num_pk").await;
    assert_eq!(
        resp.cmd(&["HGET", "1.00", "v"]).await,
        Reply::Bulk(Some("three".to_string()))
    );
    assert_eq!(
        resp.cmd(&["HGET", "01", "v"]).await,
        Reply::Bulk(Some("three".to_string()))
    );
    let hset = resp.cmd(&["HSET", "1.0", "v", "four"]).await;
    assert!(!hset.is_error(), "HSET failed: {hset:?}");
    assert_eq!(
        rows(&srv, "SELECT k, v FROM kv_num_pk ORDER BY k").await,
        ["1|four"]
    );
    srv.exec("DELETE FROM kv_num_pk WHERE k = 1.00")
        .await
        .expect("kv delete 1.00");
    assert!(rows(&srv, "SELECT k FROM kv_num_pk").await.is_empty());

    // Raw single-value numeric KV collection via RESP GET/SET/EXISTS/DEL.
    srv.exec("CREATE COLLECTION kv_raw_num (k BIGINT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create kv_raw_num");
    let mut raw_resp = srv.resp_session("kv_raw_user", "kv_raw_num").await;
    assert!(!raw_resp.cmd(&["SET", "1.00", "alpha"]).await.is_error());
    assert_eq!(
        raw_resp.cmd(&["GET", "01"]).await,
        Reply::Bulk(Some("alpha".to_string()))
    );
    assert_eq!(
        raw_resp.cmd(&["GET", "1"]).await,
        Reply::Bulk(Some("alpha".to_string()))
    );
    assert_eq!(raw_resp.cmd(&["EXISTS", "1.0"]).await, Reply::Integer(1));
    assert_eq!(raw_resp.cmd(&["DEL", "1.000"]).await, Reply::Integer(1));
    assert_eq!(raw_resp.cmd(&["GET", "1"]).await, Reply::Bulk(None));

    // Text-keyed KV collections keep raw bytes distinct.
    srv.exec("CREATE COLLECTION kv_txt_pk (k TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .expect("create kv_txt_pk");
    let mut txt_resp = srv.resp_session("kv_txt_user", "kv_txt_pk").await;
    assert!(!txt_resp.cmd(&["SET", "1", "a"]).await.is_error());
    assert!(!txt_resp.cmd(&["SET", "1.00", "b"]).await.is_error());
    assert_eq!(
        txt_resp.cmd(&["GET", "1"]).await,
        Reply::Bulk(Some("a".to_string()))
    );
    assert_eq!(
        txt_resp.cmd(&["GET", "1.00"]).await,
        Reply::Bulk(Some("b".to_string()))
    );
}
