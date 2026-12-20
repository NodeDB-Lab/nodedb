// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring document write policies enforce pre-image ownership on
//! UPDATE, UPDATE RETURNING, UPDATE without WHERE, UPSERT, ON CONFLICT DO
//! UPDATE, and explicit-transaction DML across strict and schemaless engines.

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn seed(server: &TestServer, engine: &str, collection: &str, user: &str, password: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} \
             (id TEXT PRIMARY KEY, owner TEXT, note TEXT) \
             WITH (engine='{engine}')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {collection} ({engine}): {e}"));
    for (id, owner) in [("r_mine", user), ("r_theirs", "alice")] {
        server
            .exec(&format!(
                "INSERT INTO {collection} (id, owner, note) \
                 VALUES ('{id}', '{owner}', 'before')"
            ))
            .await
            .unwrap_or_else(|e| panic!("seed {collection}/{id}: {e}"));
    }
    server.create_user(user, password, "readwrite").await;
}

async fn create_policy(server: &TestServer, policy: &str, collection: &str, scope: &str) {
    server
        .exec(&format!(
            "CREATE RLS POLICY {policy} ON {collection} {scope} \
             USING (owner = $auth.username)"
        ))
        .await
        .unwrap_or_else(|e| panic!("create policy {policy} ({scope}): {e}"));
}

async fn run_as(server: &TestServer, user: &str, password: &str, sql: &str) -> Result<(), String> {
    let (client, handle) = server
        .connect_as(user, password)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));
    let result = client.simple_query(sql).await.map(|_| ()).map_err(|e| {
        e.as_db_error()
            .map(|db| db.message().to_string())
            .unwrap_or_else(|| e.to_string())
    });
    drop(client);
    handle.abort();
    result
}

async fn run_txn_as(
    server: &TestServer,
    user: &str,
    password: &str,
    stmt: &str,
) -> Result<(), String> {
    let (client, handle) = server
        .connect_as(user, password)
        .await
        .unwrap_or_else(|e| panic!("connect txn as {user}: {e}"));
    client.simple_query("BEGIN").await.expect("begin");
    let result = client.simple_query(stmt).await.map(|_| ()).map_err(|e| {
        e.as_db_error()
            .map(|db| db.message().to_string())
            .unwrap_or_else(|| e.to_string())
    });
    let commit = match result {
        Ok(()) => client
            .simple_query("COMMIT")
            .await
            .map(|_| ())
            .map_err(|e| {
                e.as_db_error()
                    .map(|db| db.message().to_string())
                    .unwrap_or_else(|| e.to_string())
            }),
        Err(e) => {
            let _ = client.simple_query("ROLLBACK").await;
            Err(e)
        }
    };
    drop(client);
    handle.abort();
    commit
}

fn assert_rls_denied(result: Result<(), String>, what: &str) {
    match result {
        Ok(()) => panic!("{what} must be refused, but it succeeded"),
        Err(message) => assert!(
            message.contains("RLS"),
            "{what} must be refused by the RLS policy, got: {message}"
        ),
    }
}

fn row(id: &str, owner: &str, note: &str) -> Vec<String> {
    vec![id.to_string(), owner.to_string(), note.to_string()]
}

async fn stored(server: &TestServer, collection: &str) -> Vec<Vec<String>> {
    server
        .query_rows(&format!(
            "SELECT id, owner, note FROM {collection} ORDER BY id"
        ))
        .await
        .unwrap_or_else(|e| panic!("read back {collection}: {e}"))
}

async fn assert_owner_takeover_blocked(engine: &str, collection: &str, scope: &str) {
    let server = TestServer::start().await;
    let user = format!("{collection}_user");
    let pw = test_secret(&user);
    let policy = format!("{collection}_policy");
    seed(&server, engine, collection, &user, &pw).await;
    create_policy(&server, &policy, collection, scope).await;

    assert_rls_denied(
        run_as(
            &server,
            &user,
            &pw,
            &format!(
                "UPDATE {collection} SET owner = '{user}', note = 'hijacked' \
                 WHERE id = 'r_theirs'"
            ),
        )
        .await,
        &format!("{engine} {scope} UPDATE claiming another owner's row"),
    );

    assert_rls_denied(
        run_as(
            &server,
            &user,
            &pw,
            &format!(
                "UPDATE {collection} SET owner = '{user}', note = 'hijacked' \
                 WHERE id = 'r_theirs' RETURNING id, owner, note"
            ),
        )
        .await,
        &format!("{engine} {scope} UPDATE RETURNING claiming another owner's row"),
    );

    assert_rls_denied(
        run_as(
            &server,
            &user,
            &pw,
            &format!("UPDATE {collection} SET owner = '{user}', note = 'bulk_hijacked'"),
        )
        .await,
        &format!("{engine} {scope} UPDATE without WHERE claiming all rows"),
    );

    assert_rls_denied(
        run_as(
            &server,
            &user,
            &pw,
            &format!(
                "UPSERT INTO {collection} (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'upserted')"
            ),
        )
        .await,
        &format!("{engine} {scope} UPSERT targeting another owner's row"),
    );

    assert_rls_denied(
        run_as(
            &server,
            &user,
            &pw,
            &format!(
                "INSERT INTO {collection} (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'conflict_hijacked') \
                 ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
            ),
        )
        .await,
        &format!("{engine} {scope} ON CONFLICT DO UPDATE targeting another owner's row"),
    );

    assert_rls_denied(
        run_txn_as(
            &server,
            &user,
            &pw,
            &format!(
                "UPDATE {collection} SET owner = '{user}', note = 'txn_upd_hijacked' \
                 WHERE id = 'r_theirs'"
            ),
        )
        .await,
        &format!("{engine} {scope} txn UPDATE targeting another owner's row"),
    );

    assert_rls_denied(
        run_txn_as(
            &server,
            &user,
            &pw,
            &format!(
                "UPSERT INTO {collection} (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'txn_ups_hijacked')"
            ),
        )
        .await,
        &format!("{engine} {scope} txn UPSERT targeting another owner's row"),
    );

    assert_eq!(
        stored(&server, collection).await,
        vec![
            row("r_mine", &user, "before"),
            row("r_theirs", "alice", "before")
        ],
        "{engine} {scope}: refused writes must leave every row untouched"
    );

    run_as(
        &server,
        &user,
        &pw,
        &format!("UPDATE {collection} SET note = 'mine_updated' WHERE id = 'r_mine'"),
    )
    .await
    .unwrap_or_else(|e| panic!("{engine} {scope} own-row UPDATE must succeed: {e}"));

    run_as(
        &server,
        &user,
        &pw,
        &format!(
            "UPSERT INTO {collection} (id, owner, note) \
             VALUES ('r_new_upsert', '{user}', 'new_upsert')"
        ),
    )
    .await
    .unwrap_or_else(|e| panic!("{engine} {scope} new-row UPSERT must succeed: {e}"));

    run_as(
        &server,
        &user,
        &pw,
        &format!(
            "INSERT INTO {collection} (id, owner, note) \
             VALUES ('r_new_conflict', '{user}', 'new_conflict') \
             ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
        ),
    )
    .await
    .unwrap_or_else(|e| panic!("{engine} {scope} new-row ON CONFLICT must succeed: {e}"));

    run_as(
        &server,
        &user,
        &pw,
        &format!(
            "UPSERT INTO {collection} (id, owner, note) \
             VALUES ('r_mine', '{user}', 'mine_upserted')"
        ),
    )
    .await
    .unwrap_or_else(|e| panic!("{engine} {scope} own-row UPSERT must succeed: {e}"));

    assert_eq!(
        stored(&server, collection).await,
        vec![
            row("r_mine", &user, "mine_upserted"),
            row("r_new_conflict", &user, "new_conflict"),
            row("r_new_upsert", &user, "new_upsert"),
            row("r_theirs", "alice", "before"),
        ],
        "{engine} {scope}: own-row and new-row writes must persist while alice stays intact"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_for_write_blocks_owner_takeover() {
    assert_owner_takeover_blocked("document_strict", "doc_strict_write", "FOR WRITE").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_strict_for_all_blocks_owner_takeover() {
    assert_owner_takeover_blocked("document_strict", "doc_strict_all", "FOR ALL").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_schemaless_for_write_blocks_owner_takeover() {
    assert_owner_takeover_blocked("document_schemaless", "doc_schemaless_write", "FOR WRITE").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn document_schemaless_for_all_blocks_owner_takeover() {
    assert_owner_takeover_blocked("document_schemaless", "doc_schemaless_all", "FOR ALL").await;
}
