// SPDX-License-Identifier: BUSL-1.1

//! Preconditions for writing to a `Shadowed` clone:
//!
//! 1. Caller authorization (target collection grant + source read grant) must
//!    pass BEFORE any clone copy-up or tombstone is recorded.
//! 2. Under a write policy (`FOR ALL` or `FOR WRITE`) on a shadowed clone,
//!    writes targeting non-target source rows that are unseen, absent, or
//!    disallowed by write policy fail closed identically with SQLSTATE `55006`
//!    (`CloneWriteRequiresMaterialize`) so hidden, protected, and absent keys
//!    never diverge and no tombstone or copy-up is recorded, while disallowed
//!    fixed incoming KV bodies fail upfront with `42501`.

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

async fn run_as_sqlstate(
    server: &TestServer,
    user: &str,
    password: &str,
    database: &str,
    sql: &str,
) -> Result<(), (String, String)> {
    let (client, handle) = server
        .connect_as_database(user, password, database)
        .await
        .unwrap_or_else(|e| panic!("connect as {user} on {database}: {e}"));
    let outcome = match client.simple_query(sql).await {
        Ok(_) => Ok(()),
        Err(e) => Err(match e.as_db_error() {
            Some(db) => (db.code().code().to_string(), db.message().to_string()),
            None => (String::new(), format!("{e:?}")),
        }),
    };
    drop(client);
    handle.abort();
    outcome
}

fn assert_refused(res: Result<(), (String, String)>, expected_code: &str, what: &str) {
    match res {
        Ok(()) => panic!("{what} must fail with SQLSTATE {expected_code}, but succeeded"),
        Err((code, msg)) => {
            assert_eq!(
                code, expected_code,
                "{what}: unexpected error message `{msg}`"
            );
        }
    }
}

async fn db_rows(server: &TestServer, database: &str, sql: &str) -> Vec<Vec<String>> {
    exec(server, &format!("USE DATABASE {database}")).await;
    server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("read `{sql}` in {database}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unauthorized_writer_triggers_no_clone_cow_or_tombstone() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE DATABASE cwp_auth_src",
        "USE DATABASE cwp_auth_src",
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (engine='document_schemaless')",
        "CREATE COLLECTION items (id TEXT PRIMARY KEY, owner TEXT, v TEXT) WITH (engine='kv')",
        "INSERT INTO docs (id, owner, body) VALUES ('a1', 'alice', 'src'), ('b1', 'bob', 'src')",
        "INSERT INTO items (id, owner, v) VALUES ('a1', 'alice', 'src'), ('b1', 'bob', 'src')",
        "USE DATABASE default",
        "CLONE DATABASE cwp_auth_clone FROM cwp_auth_src LATEST",
    ] {
        exec(&server, sql).await;
    }

    let ro_user = "cwp_readonly";
    let ro_pw = test_secret(ro_user);
    let nosrc_user = "cwp_no_source";
    let nosrc_pw = test_secret(nosrc_user);
    for sql in [
        format!("CREATE USER {ro_user} WITH PASSWORD '{ro_pw}' ROLE readonly"),
        format!("GRANT ALL ON DATABASE cwp_auth_src TO {ro_user}"),
        format!("GRANT ALL ON DATABASE cwp_auth_clone TO {ro_user}"),
        format!("CREATE USER {nosrc_user} WITH PASSWORD '{nosrc_pw}' ROLE readwrite"),
        format!("GRANT ALL ON DATABASE cwp_auth_clone TO {nosrc_user}"),
    ] {
        exec(&server, &sql).await;
    }

    let attempts = [
        "UPDATE docs SET body = 'tampered' WHERE id = 'a1'",
        "DELETE FROM docs WHERE id = 'a1'",
        "INSERT INTO docs (id, owner, body) VALUES ('a1', 'bob', 'tampered')",
        "DELETE FROM items WHERE id = 'a1'",
        "INSERT INTO items (id, owner, v) VALUES ('a1', 'bob', 'tampered')",
    ];

    for (user, pw) in [(ro_user, ro_pw.as_str()), (nosrc_user, nosrc_pw.as_str())] {
        for sql in attempts {
            let res = run_as_sqlstate(&server, user, pw, "cwp_auth_clone", sql).await;
            assert_refused(res, "42501", &format!("{user}: {sql}"));
        }
    }

    let expected_docs = vec![
        vec!["a1".to_string(), "alice".to_string(), "src".to_string()],
        vec!["b1".to_string(), "bob".to_string(), "src".to_string()],
    ];
    let expected_kv = vec![
        vec!["a1".to_string(), "alice".to_string(), "src".to_string()],
        vec!["b1".to_string(), "bob".to_string(), "src".to_string()],
    ];
    assert_eq!(
        db_rows(
            &server,
            "cwp_auth_clone",
            "SELECT id, owner, body FROM docs ORDER BY id"
        )
        .await,
        expected_docs,
        "unauthorized clone writes must neither copy up nor tombstone docs"
    );
    assert_eq!(
        db_rows(
            &server,
            "cwp_auth_clone",
            "SELECT id, owner, v FROM items ORDER BY id"
        )
        .await,
        expected_kv,
        "unauthorized clone writes must neither overwrite nor tombstone kv items"
    );
    assert_eq!(
        db_rows(
            &server,
            "cwp_auth_src",
            "SELECT id, owner, body FROM docs ORDER BY id"
        )
        .await,
        expected_docs
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn policed_delete_and_on_conflict_of_unseen_or_absent_return_55006() {
    let server = TestServer::start().await;
    let bob = "cwp_bob";
    let bob_pw = test_secret(bob);

    for sql in [
        "CREATE DATABASE cwp_pol_src",
        "USE DATABASE cwp_pol_src",
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (engine='document_schemaless')",
        "CREATE COLLECTION items (id TEXT PRIMARY KEY, owner TEXT, v TEXT) WITH (engine='kv')",
        &format!(
            "INSERT INTO docs (id, owner, body) VALUES \
             ('a1', 'alice', 'orig_a'), ('b1', '{bob}', 'orig_b')"
        ),
        &format!(
            "INSERT INTO items (id, owner, v) VALUES \
             ('a1', 'alice', 'orig_a'), ('b1', '{bob}', 'orig_b')"
        ),
        "USE DATABASE default",
        "CLONE DATABASE cwp_pol_clone FROM cwp_pol_src LATEST",
        "USE DATABASE cwp_pol_clone",
        "CREATE RLS POLICY p_docs ON docs FOR ALL USING (owner = $auth.username)",
        "CREATE RLS POLICY p_kv ON items FOR ALL USING (owner = $auth.username)",
        &format!("CREATE USER {bob} WITH PASSWORD '{bob_pw}' ROLE readwrite"),
        &format!("GRANT ALL ON DATABASE cwp_pol_src TO {bob}"),
        &format!("GRANT ALL ON DATABASE cwp_pol_clone TO {bob}"),
    ] {
        exec(&server, sql).await;
    }

    let must_require_materialize = [
        "DELETE FROM docs WHERE id = 'a1'",
        "DELETE FROM docs WHERE id = 'missing'",
        "DELETE FROM items WHERE id = 'a1'",
        "DELETE FROM items WHERE id = 'missing'",
        &format!(
            "INSERT INTO items (id, owner, v) VALUES ('a1', '{bob}', 'hijack') \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"
        ),
        &format!(
            "INSERT INTO items (id, owner, v) VALUES ('missing', '{bob}', 'new') \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"
        ),
        &format!(
            "INSERT INTO docs (id, owner, body) VALUES ('a1', '{bob}', 'hijack') \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"
        ),
        &format!(
            "INSERT INTO docs (id, owner, body) VALUES ('missing', '{bob}', 'new') \
             ON CONFLICT (id) DO UPDATE SET body = EXCLUDED.body"
        ),
    ];

    for sql in must_require_materialize {
        let res = run_as_sqlstate(&server, bob, &bob_pw, "cwp_pol_clone", sql).await;
        assert_refused(res, "55006", sql);
    }

    // Bob's own source rows stay writable in the clone under the policy.
    run_as_sqlstate(
        &server,
        bob,
        &bob_pw,
        "cwp_pol_clone",
        "UPDATE docs SET body = 'bob_updated' WHERE id = 'b1'",
    )
    .await
    .expect("own document row update must succeed in clone");
    run_as_sqlstate(
        &server,
        bob,
        &bob_pw,
        "cwp_pol_clone",
        "DELETE FROM items WHERE id = 'b1'",
    )
    .await
    .expect("own KV row delete must succeed in clone");

    // Refused writes left Alice's rows intact in both clone and source.
    let mut clone_docs = db_rows(
        &server,
        "cwp_pol_clone",
        "SELECT id, owner, body FROM docs ORDER BY id",
    )
    .await;
    clone_docs.sort();
    assert_eq!(
        clone_docs,
        vec![
            vec!["a1".to_string(), "alice".to_string(), "orig_a".to_string()],
            vec!["b1".to_string(), bob.to_string(), "bob_updated".to_string()],
        ]
    );
    assert_eq!(
        db_rows(
            &server,
            "cwp_pol_clone",
            "SELECT id, owner, v FROM items ORDER BY id"
        )
        .await,
        vec![vec![
            "a1".to_string(),
            "alice".to_string(),
            "orig_a".to_string()
        ]]
    );
    assert_eq!(
        db_rows(
            &server,
            "cwp_pol_src",
            "SELECT id, v FROM items ORDER BY id"
        )
        .await,
        vec![
            vec!["a1".to_string(), "orig_a".to_string()],
            vec!["b1".to_string(), "orig_b".to_string()],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn for_write_policy_refuses_takeover_without_cow_or_tombstone() {
    let server = TestServer::start().await;
    let bob = "cwp_fw_bob";
    let bob_pw = test_secret(bob);

    for sql in [
        "CREATE DATABASE cwp_fw_src",
        "USE DATABASE cwp_fw_src",
        "CREATE COLLECTION docs (id TEXT PRIMARY KEY, owner TEXT, body TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION items (id TEXT PRIMARY KEY, owner TEXT, v TEXT) WITH (engine='kv')",
        "INSERT INTO docs (id, owner, body) VALUES ('a1', 'alice', 'orig_a')",
        "INSERT INTO items (id, owner, v) VALUES ('a1', 'alice', 'orig_a')",
        "USE DATABASE default",
        "CLONE DATABASE cwp_fw_clone FROM cwp_fw_src LATEST",
        "USE DATABASE cwp_fw_clone",
        "CREATE RLS POLICY p_fw_docs ON docs FOR WRITE USING (owner = $auth.username)",
        "CREATE RLS POLICY p_fw_kv ON items FOR WRITE USING (owner = $auth.username)",
        &format!("CREATE USER {bob} WITH PASSWORD '{bob_pw}' ROLE readwrite"),
        &format!("GRANT ALL ON DATABASE cwp_fw_src TO {bob}"),
        &format!("GRANT ALL ON DATABASE cwp_fw_clone TO {bob}"),
    ] {
        exec(&server, sql).await;
    }

    let source_refusals = [
        "DELETE FROM docs WHERE id = 'a1'",
        &format!("UPDATE docs SET owner = '{bob}', body = 'stolen' WHERE id = 'a1'"),
        "DELETE FROM items WHERE id = 'a1'",
        &format!(
            "INSERT INTO items (id, owner, v) VALUES ('a1', '{bob}', 'stolen') \
             ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner"
        ),
        "DELETE FROM items WHERE id = 'missing'",
        &format!(
            "INSERT INTO items (id, owner, v) VALUES ('missing', '{bob}', 'x') \
             ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v"
        ),
    ];
    for sql in source_refusals {
        let res = run_as_sqlstate(&server, bob, &bob_pw, "cwp_fw_clone", sql).await;
        assert_refused(res, "55006", sql);
    }

    for key in ["a1", "missing"] {
        let sql = format!("INSERT INTO items (id, owner, v) VALUES ('{key}', 'alice', 'forged')");
        let res = run_as_sqlstate(&server, bob, &bob_pw, "cwp_fw_clone", &sql).await;
        assert_refused(res, "42501", &sql);
    }

    // Alice's row must still read once with its original values in the clone.
    assert_eq!(
        db_rows(
            &server,
            "cwp_fw_clone",
            "SELECT id, owner, body FROM docs WHERE id = 'a1'"
        )
        .await,
        vec![vec![
            "a1".to_string(),
            "alice".to_string(),
            "orig_a".to_string()
        ]]
    );
    assert_eq!(
        db_rows(
            &server,
            "cwp_fw_clone",
            "SELECT id, owner, v FROM items WHERE id = 'a1'"
        )
        .await,
        vec![vec![
            "a1".to_string(),
            "alice".to_string(),
            "orig_a".to_string()
        ]]
    );
}
