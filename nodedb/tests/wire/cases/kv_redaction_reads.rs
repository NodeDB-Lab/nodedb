// SPDX-License-Identifier: BUSL-1.1

//! Wire tests verifying `TOPK`, `RANGE`, `RANK`, `WEIGHTED_PICK`, `KV_GETSET`,
//! and `KV_CAS` enforce row read policies, fenced permission trees, and column
//! redaction matching planned SQL (and native SQLSTATE parity).

use base64::Engine as _;
use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::Value;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::{OpCode, TextFields};

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn run_named_as(
    server: &TestServer,
    user: &str,
    pw: &str,
    sql: &str,
) -> Result<Vec<std::collections::HashMap<String, String>>, (String, String)> {
    let (client, handle) = server
        .connect_as(user, pw)
        .await
        .map_err(|e| (String::new(), e))?;
    let res = client.simple_query(sql).await;
    drop(client);
    handle.abort();
    match res {
        Ok(msgs) => {
            let mut rows = Vec::new();
            for m in msgs {
                if let tokio_postgres::SimpleQueryMessage::Row(row) = m {
                    let names: Vec<String> =
                        row.columns().iter().map(|c| c.name().to_string()).collect();
                    let mut map = std::collections::HashMap::with_capacity(names.len());
                    for (i, name) in names.into_iter().enumerate() {
                        map.insert(name, row.get(i).unwrap_or("NULL").to_string());
                    }
                    rows.push(map);
                }
            }
            Ok(rows)
        }
        Err(e) => Err(e.as_db_error().map_or_else(
            || (String::new(), e.to_string()),
            |db| (db.code().code().to_string(), db.message().to_string()),
        )),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sorted_index_and_weighted_pick_enforce_rls_and_redaction() {
    let server = TestServer::start().await;
    let reader_pw = test_secret("kv_sr_reader");
    server
        .create_user("kv_sr_reader", &reader_pw, "readwrite")
        .await;

    // 1. Declared PK redacted: TOPK/RANGE/WEIGHTED_PICK mask key; RANK refuses 42501.
    for sql in [
        "CREATE COLLECTION kv_pk_red (id TEXT PRIMARY KEY, score INT, weight INT, tag TEXT) \
         WITH (engine='kv')",
        "INSERT INTO kv_pk_red (id, score, weight, tag) VALUES \
         ('secret-alice', 100, 10, 'pub'), \
         ('secret-bob', 50, 20, 'pub')",
        "CREATE SORTED INDEX idx_kv_pk_red ON kv_pk_red (score DESC) KEY id",
        "CREATE REDACTION POLICY p_kv_pk_red ON kv_pk_red FOR ROLE readwrite (id MASK '***')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    for sql in [
        "SELECT * FROM TOPK(idx_kv_pk_red, 5)",
        "SELECT * FROM RANGE(idx_kv_pk_red, 0, 200)",
        "SELECT * FROM WEIGHTED_PICK('kv_pk_red', weight => 'weight', count => 2, SEED => 's')",
    ] {
        let rows = run_named_as(&server, "kv_sr_reader", &reader_pw, sql)
            .await
            .unwrap_or_else(|e| panic!("{sql} must succeed with masked keys: {e:?}"));
        assert_eq!(rows.len(), 2, "{sql}: {rows:?}");
        for row in &rows {
            assert_eq!(
                row.get("key").map(String::as_str),
                Some("***"),
                "{sql}: {row:?}"
            );
        }
    }

    // Native TOPK and RANGE mask the returned key column too.
    let mut native = open_trust_session(server.native_port, "kv_sr_reader").await;
    for (seq, op, fields) in [
        (
            2u64,
            OpCode::KvSortedIndexTopK,
            TextFields {
                index_name: Some("idx_kv_pk_red".to_string()),
                top_k_count: Some(5),
                ..Default::default()
            },
        ),
        (
            3u64,
            OpCode::KvSortedIndexRange,
            TextFields {
                index_name: Some("idx_kv_pk_red".to_string()),
                score_min: Some(Value::Integer(0)),
                score_max: Some(Value::Integer(200)),
                ..Default::default()
            },
        ),
    ] {
        let resp = send_request(&mut native, seq, op, fields).await;
        assert_eq!(resp.status, ResponseStatus::Ok, "{op:?}: {resp:?}");
        let cols = resp.columns.expect("columns");
        let key_idx = cols.iter().position(|c| c == "key").expect("key column");
        let rows = resp.rows.expect("rows");
        assert_eq!(rows.len(), 2);
        for row in rows {
            assert_eq!(row[key_idx], Value::String("***".to_owned()));
        }
    }

    let rank_err = run_named_as(
        &server,
        "kv_sr_reader",
        &reader_pw,
        "SELECT RANK(idx_kv_pk_red, 'secret-alice')",
    )
    .await
    .expect_err("RANK lookup by redacted PK must refuse");
    assert_eq!(rank_err.0, "42501");

    // 2. Redacted sort/weight column refuses ordering/sampling, while unredacted count works.
    for sql in [
        "CREATE COLLECTION kv_score_red (id TEXT PRIMARY KEY, score INT, weight INT) \
         WITH (engine='kv')",
        "INSERT INTO kv_score_red (id, score, weight) VALUES ('p1', 10, 5), ('p2', 20, 15)",
        "CREATE SORTED INDEX idx_kv_score_red ON kv_score_red (score DESC) KEY id",
        "CREATE REDACTION POLICY p_kv_score_red ON kv_score_red FOR ROLE readwrite (score MASK '***')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "SELECT * FROM TOPK(idx_kv_score_red, 5)",
        "SELECT * FROM RANGE(idx_kv_score_red, 0, 100)",
        "SELECT RANK(idx_kv_score_red, 'p1')",
    ] {
        let err = run_named_as(&server, "kv_sr_reader", &reader_pw, sql)
            .await
            .expect_err("redacted sort column must refuse");
        assert_eq!(err.0, "42501", "{sql}: {err:?}");
    }
    assert!(
        run_named_as(
            &server,
            "kv_sr_reader",
            &reader_pw,
            "SELECT SORTED_COUNT(idx_kv_score_red)"
        )
        .await
        .is_ok(),
        "SORTED_COUNT reads no redacted column"
    );
    assert!(
        run_named_as(
            &server,
            "kv_sr_reader",
            &reader_pw,
            "SELECT * FROM WEIGHTED_PICK('kv_score_red', weight => 'score', count => 1)"
        )
        .await
        .is_err(),
        "WEIGHTED_PICK on redacted weight column must refuse"
    );

    // 3. RLS read policy refuses TOPK/RANGE (0A000) and filters WEIGHTED_PICK.
    for sql in [
        "CREATE COLLECTION kv_rls_pick (id TEXT PRIMARY KEY, owner TEXT, score INT, weight INT) \
         WITH (engine='kv')",
        "INSERT INTO kv_rls_pick (id, owner, score, weight) VALUES \
         ('mine', 'kv_sr_reader', 10, 5), \
         ('theirs', 'other_user', 99, 50)",
        "CREATE SORTED INDEX idx_kv_rls ON kv_rls_pick (score DESC) KEY id",
        "CREATE RLS POLICY p_kv_rls ON kv_rls_pick FOR READ USING (owner = $auth.username)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "SELECT * FROM TOPK(idx_kv_rls, 5)",
        "SELECT * FROM RANGE(idx_kv_rls, 0, 100)",
    ] {
        let err = run_named_as(&server, "kv_sr_reader", &reader_pw, sql)
            .await
            .expect_err("RLS must refuse sorted index read");
        assert_eq!(err.0, "0A000", "{sql}: {err:?}");
    }
    let picked = run_named_as(
        &server,
        "kv_sr_reader",
        &reader_pw,
        "SELECT * FROM WEIGHTED_PICK('kv_rls_pick', weight => 'weight', count => 1, SEED => 's')",
    )
    .await
    .expect("WEIGHTED_PICK under read RLS");
    assert_eq!(picked.len(), 1);
    assert_eq!(picked[0].get("key").map(String::as_str), Some("mine"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_getset_and_kv_cas_enforce_rls_redaction_and_native_sqlstate() {
    let server = TestServer::start().await;
    let reader_pw = test_secret("kv_at_reader");
    server
        .create_user("kv_at_reader", &reader_pw, "readwrite")
        .await;

    // 1. Value MASK '***': KV_CAS refused 42501; KV_GETSET returns base64("***").
    for sql in [
        "CREATE COLLECTION kv_raw_val (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "INSERT INTO kv_raw_val (key, value) VALUES ('item1', 'clear-secret')",
        "CREATE REDACTION POLICY p_raw_val ON kv_raw_val FOR ROLE readwrite (value MASK '***')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    let cas_err = run_named_as(
        &server,
        "kv_at_reader",
        &reader_pw,
        "SELECT KV_CAS('kv_raw_val', 'item1', 'clear-secret', 'hacked')",
    )
    .await
    .expect_err("KV_CAS must refuse probing a redacted value column");
    assert_eq!(cas_err.0, "42501");

    let getset_rows = run_named_as(
        &server,
        "kv_at_reader",
        &reader_pw,
        "SELECT KV_GETSET('kv_raw_val', 'item1', 'next-val')",
    )
    .await
    .expect("KV_GETSET with unredacted key and masked value must succeed");
    let getset_json: serde_json::Value =
        serde_json::from_str(&getset_rows[0]["kv_getset"]).expect("getset json");
    let old_b64 = getset_json["old_value"].as_str().expect("old_value string");
    let old_bytes = base64::engine::general_purpose::STANDARD
        .decode(old_b64)
        .expect("base64 decode");
    assert_eq!(old_bytes, b"***");

    // 2. Value NULL: KV_GETSET degrades replaced value to JSON null.
    for sql in [
        "CREATE COLLECTION kv_raw_null (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "INSERT INTO kv_raw_null (key, value) VALUES ('item1', 'clear-secret')",
        "CREATE REDACTION POLICY p_raw_null ON kv_raw_null FOR ROLE readwrite (value NULL)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let null_rows = run_named_as(
        &server,
        "kv_at_reader",
        &reader_pw,
        "SELECT KV_GETSET('kv_raw_null', 'item1', 'next-val')",
    )
    .await
    .expect("KV_GETSET with NULL rule");
    let null_json: serde_json::Value =
        serde_json::from_str(&null_rows[0]["kv_getset"]).expect("null json");
    assert_eq!(null_json["old_value"], serde_json::Value::Null);

    // 3. Redacted declared PK refuses both KV_GETSET and KV_CAS with 42501.
    for sql in [
        "CREATE COLLECTION kv_pk_at (email TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "INSERT INTO kv_pk_at (email, value) VALUES ('a@b.c', 'v1')",
        "CREATE REDACTION POLICY p_pk_at ON kv_pk_at FOR ROLE readwrite (email MASK '***')",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in [
        "SELECT KV_GETSET('kv_pk_at', 'a@b.c', 'v2')",
        "SELECT KV_CAS('kv_pk_at', 'a@b.c', 'v1', 'v2')",
    ] {
        let err = run_named_as(&server, "kv_at_reader", &reader_pw, sql)
            .await
            .expect_err("redacted PK atomic must refuse");
        assert_eq!(err.0, "42501", "{sql}: {err:?}");
    }

    // 4. Native OpCode::KvCas against RLS policy must return SQLSTATE 0A000 (not 42501).
    for sql in [
        "CREATE COLLECTION kv_rls_at (key TEXT PRIMARY KEY, owner TEXT, note TEXT) \
         WITH (engine='kv')",
        "INSERT INTO kv_rls_at (key, owner, note) VALUES ('k1', 'other_user', 'v1')",
        "CREATE RLS POLICY p_rls_at ON kv_rls_at FOR READ USING (owner = $auth.username)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let sql_cas_err = run_named_as(
        &server,
        "kv_at_reader",
        &reader_pw,
        "SELECT KV_CAS('kv_rls_at', 'k1', 'v1', 'v2')",
    )
    .await
    .expect_err("SQL KV_CAS under read RLS must refuse");
    assert_eq!(sql_cas_err.0, "0A000");

    let mut native = open_trust_session(server.native_port, "kv_at_reader").await;
    let native_cas = send_request(
        &mut native,
        10,
        OpCode::KvCas,
        TextFields {
            collection: Some("kv_rls_at".to_string()),
            key: Some("k1".to_string()),
            expected: Some(b"v1".to_vec()),
            new_value: Some(b"v2".to_vec()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(native_cas.status, ResponseStatus::Error);
    let err = native_cas.error.expect("native KvCas error");
    assert_eq!(
        err.code, "0A000",
        "native PolicyUnenforceable must map to 0A000: {}",
        err.message
    );
}
