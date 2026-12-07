// SPDX-License-Identifier: BUSL-1.1

//! Policed KV writes on a `Shadowed` clone must never act as a key-existence
//! oracle or permit an unauthorized writer to suppress/overwrite a hidden row,
//! while unpoliced KV clone writes retain unconditional source-key suppression.

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-secret", std::process::id())
}

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("SQL failed `{sql}`: {e}"));
}

async fn outcome_for_user(
    server: &TestServer,
    user: &str,
    password: &str,
    database: &str,
    sql: &str,
) -> Result<Vec<Vec<String>>, (String, String)> {
    let (client, handle) = server
        .connect_as_database(user, password, database)
        .await
        .unwrap_or_else(|e| panic!("connect as {user} on {database}: {e}"));
    let outcome = match client.simple_query(sql).await {
        Ok(msgs) => {
            let rows = msgs
                .iter()
                .filter_map(|m| match m {
                    tokio_postgres::SimpleQueryMessage::Row(row) => Some(
                        (0..row.len())
                            .map(|i| row.get(i).unwrap_or("").to_string())
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                })
                .collect();
            Ok(rows)
        }
        Err(e) => Err(match e.as_db_error() {
            Some(db) => (db.code().code().to_string(), db.message().to_string()),
            None => (String::new(), format!("{e:?}")),
        }),
    };
    drop(client);
    handle.abort();
    outcome
}

fn oracle_signature(res: &Result<Vec<Vec<String>>, (String, String)>) -> String {
    match res {
        Ok(_) => "OK".to_string(),
        Err((code, msg)) => format!("ERR:{code}:{}", msg.contains("RLS")),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hidden_source_key_and_absent_key_answer_identically_under_write_policy() {
    let server = TestServer::start().await;
    let bob = "ckpo_bob";
    let bob_pw = test_secret(bob);
    let alice = "alice";
    let alice_pw = test_secret(alice);

    for sql in [
        "CREATE DATABASE ckpo_src",
        "USE DATABASE ckpo_src",
        "CREATE COLLECTION items (k TEXT PRIMARY KEY, owner TEXT, v TEXT) WITH (engine='kv')",
        &format!(
            "INSERT INTO items (k, owner, v) VALUES \
             ('k_alice', 'alice', 'top-secret'), ('k_bob', '{bob}', 'bob-orig')"
        ),
        "USE DATABASE default",
        "CLONE DATABASE ckpo_clone FROM ckpo_src LATEST",
        "USE DATABASE ckpo_clone",
        "CREATE RLS POLICY ckpo_all ON items FOR ALL USING (owner = $auth.username)",
        &format!("CREATE USER {bob} WITH PASSWORD '{bob_pw}' ROLE readwrite"),
        &format!("GRANT ALL ON DATABASE ckpo_src TO {bob}"),
        &format!("GRANT ALL ON DATABASE ckpo_clone TO {bob}"),
        &format!("CREATE USER {alice} WITH PASSWORD '{alice_pw}' ROLE readwrite"),
        &format!("GRANT ALL ON DATABASE ckpo_src TO {alice}"),
        &format!("GRANT ALL ON DATABASE ckpo_clone TO {alice}"),
    ] {
        exec(&server, sql).await;
    }

    type KeyShapeFn = fn(&str, &str) -> String;
    let key_shapes: &[(&str, KeyShapeFn)] = &[
        ("delete", |_bob, key| {
            format!("DELETE FROM items WHERE k = '{key}'")
        }),
        ("insert", |bob, key| {
            format!("INSERT INTO items (k, owner, v) VALUES ('{key}', '{bob}', 'hijack')")
        }),
        ("upsert", |bob, key| {
            format!("UPSERT INTO items (k, owner, v) VALUES ('{key}', '{bob}', 'hijack')")
        }),
        ("on_conflict_nothing", |bob, key| {
            format!(
                "INSERT INTO items (k, owner, v) VALUES ('{key}', '{bob}', 'hijack') \
                 ON CONFLICT DO NOTHING"
            )
        }),
        ("on_conflict_update", |bob, key| {
            format!(
                "INSERT INTO items (k, owner, v) VALUES ('{key}', '{bob}', 'hijack') \
                 ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"
            )
        }),
        ("field_update", |_bob, key| {
            format!("UPDATE items SET v = 'hijack' WHERE k = '{key}'")
        }),
    ];

    for (shape, build_sql) in key_shapes {
        let hidden_res = outcome_for_user(
            &server,
            bob,
            &bob_pw,
            "ckpo_clone",
            &build_sql(bob, "k_alice"),
        )
        .await;
        let absent_res = outcome_for_user(
            &server,
            bob,
            &bob_pw,
            "ckpo_clone",
            &build_sql(bob, "k_absent"),
        )
        .await;

        assert_eq!(
            oracle_signature(&hidden_res),
            oracle_signature(&absent_res),
            "key-existence oracle leaked via `{shape}`: hidden={hidden_res:?}, absent={absent_res:?}"
        );
        let Err((code, _)) = hidden_res else {
            panic!("policed shadowed clone `{shape}` on unseen key must refuse with 55006");
        };
        assert_eq!(code, "55006", "{shape}: unexpected refusal SQLSTATE");
    }

    // Disallowed incoming owner fails identically via upfront write policy without probing source.
    for key in ["k_alice", "k_absent"] {
        let sql = format!("INSERT INTO items (k, owner, v) VALUES ('{key}', 'alice', 'forged')");
        let res = outcome_for_user(&server, bob, &bob_pw, "ckpo_clone", &sql).await;
        match res {
            Err((code, _)) => assert_eq!(code, "42501", "{sql}"),
            Ok(_) => panic!("disallowed incoming body must fail 42501: {sql}"),
        }
    }

    // Bob's visible source key obeys normal SQL semantics under `keeps_stored_row`.
    let dup = outcome_for_user(
        &server,
        bob,
        &bob_pw,
        "ckpo_clone",
        &format!("INSERT INTO items (k, owner, v) VALUES ('k_bob', '{bob}', 'dup')"),
    )
    .await;
    match dup {
        Err((code, _)) => assert_eq!(code, "23505", "INSERT of existing own key must raise 23505"),
        Ok(_) => panic!("policed INSERT over existing source key must not overwrite"),
    }

    outcome_for_user(
        &server,
        bob,
        &bob_pw,
        "ckpo_clone",
        &format!(
            "INSERT INTO items (k, owner, v) VALUES ('k_bob', '{bob}', 'skipped') \
             ON CONFLICT DO NOTHING"
        ),
    )
    .await
    .expect("ON CONFLICT DO NOTHING must keep Bob's existing source row");
    assert_eq!(
        outcome_for_user(
            &server,
            bob,
            &bob_pw,
            "ckpo_clone",
            "SELECT v FROM items WHERE k = 'k_bob'",
        )
        .await
        .expect("select k_bob"),
        vec![vec!["bob-orig".to_string()]]
    );

    outcome_for_user(
        &server,
        bob,
        &bob_pw,
        "ckpo_clone",
        &format!(
            "INSERT INTO items (k, owner, v) VALUES ('k_bob', '{bob}', 'merged') \
             ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v"
        ),
    )
    .await
    .expect("ON CONFLICT DO UPDATE on Bob's own source row must succeed via copy-up");
    assert_eq!(
        outcome_for_user(
            &server,
            bob,
            &bob_pw,
            "ckpo_clone",
            "SELECT v FROM items WHERE k = 'k_bob'",
        )
        .await
        .expect("select merged k_bob"),
        vec![vec!["merged".to_string()]]
    );

    // Alice's row was neither tombstoned nor overwritten by Bob's probes.
    assert_eq!(
        outcome_for_user(
            &server,
            alice,
            &alice_pw,
            "ckpo_clone",
            "SELECT k, v FROM items WHERE k = 'k_alice'",
        )
        .await
        .expect("Alice reads k_alice in clone"),
        vec![vec!["k_alice".to_string(), "top-secret".to_string()]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_kv_insert_of_source_key_without_write_policy_still_works() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE ckpo_nopol_src",
        "USE DATABASE ckpo_nopol_src",
        "CREATE COLLECTION items (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')",
        "INSERT INTO items (k, v) VALUES ('k1', 'from-source')",
        "USE DATABASE default",
        "CLONE DATABASE ckpo_nopol_clone FROM ckpo_nopol_src LATEST",
        "USE DATABASE ckpo_nopol_clone",
        "INSERT INTO items (k, v) VALUES ('k1', 'from-clone')",
    ] {
        exec(&server, sql).await;
    }

    let rows = server
        .query_rows("SELECT v FROM items WHERE k = 'k1'")
        .await
        .expect("SELECT k1 in unpoliced clone");
    assert_eq!(rows, vec![vec!["from-clone".to_string()]]);

    exec(&server, "USE DATABASE ckpo_nopol_src").await;
    let src_rows = server
        .query_rows("SELECT v FROM items WHERE k = 'k1'")
        .await
        .expect("SELECT k1 in source");
    assert_eq!(src_rows, vec![vec!["from-source".to_string()]]);
}
