// SPDX-License-Identifier: BUSL-1.1

//! Wire tests ensuring a columnar write policy governs replaced and displaced
//! rows as well as incoming post-images across SQL and native paths.

use nodedb_test_support::native_harness::{open_trust_session, send_request};
use nodedb_types::protocol::OpCode;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;

use crate::harness::TestServer;

fn test_secret(label: &str) -> String {
    format!("{label}-{}-pw", std::process::id())
}

async fn write_policy(server: &TestServer, policy: &str, collection: &str) {
    server
        .exec(&format!(
            "CREATE RLS POLICY {policy} ON {collection} FOR WRITE \
             USING (owner = $auth.username)"
        ))
        .await
        .unwrap_or_else(|e| panic!("create write policy {policy}: {e}"));
}

async fn seed(server: &TestServer, collection: &str, user: &str, password: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {collection} \
             (id TEXT PRIMARY KEY, owner TEXT, note TEXT) \
             WITH (engine='columnar')"
        ))
        .await
        .unwrap_or_else(|e| panic!("create {collection}: {e}"));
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

fn assert_rls_denied(result: Result<(), String>, what: &str) {
    match result {
        Ok(()) => panic!("{what} must be refused, but it succeeded"),
        Err(message) => assert!(
            message.contains("RLS"),
            "{what} must be refused by the RLS policy, got: {message}"
        ),
    }
}

async fn stored(server: &TestServer, collection: &str) -> Vec<Vec<String>> {
    server
        .query_rows(&format!(
            "SELECT id, owner, note FROM {collection} ORDER BY id"
        ))
        .await
        .unwrap_or_else(|e| panic!("read back {collection}: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_upsert_and_on_conflict_cannot_take_over_another_owners_row() {
    let server = TestServer::start().await;
    let user = "col_takeover_sql_user";
    let pw = test_secret(user);
    seed(&server, "col_takeover_sql", user, &pw).await;
    write_policy(&server, "col_takeover_sql_owner", "col_takeover_sql").await;

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPSERT INTO col_takeover_sql (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'hijacked')"
            ),
        )
        .await,
        "UPSERT claiming ownership of another owner's row",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPSERT INTO col_takeover_sql (id, owner, note) \
                 VALUES ('r_ok', '{user}', 'ok'), ('r_theirs', '{user}', 'hijacked')"
            ),
        )
        .await,
        "multi-row UPSERT mixing own new row and another owner's key",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "INSERT INTO col_takeover_sql (id, owner, note) \
                 VALUES ('r_theirs', '{user}', 'hijacked') \
                 ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
            ),
        )
        .await,
        "ON CONFLICT DO UPDATE claiming ownership of another owner's row",
    );

    assert_eq!(
        stored(&server, "col_takeover_sql").await,
        vec![
            vec!["r_mine".to_string(), user.to_string(), "before".to_string()],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ],
        "refused upserts must leave every row untouched"
    );

    run_as(
        &server,
        user,
        &pw,
        &format!(
            "UPSERT INTO col_takeover_sql (id, owner, note) \
             VALUES ('r_mine', '{user}', 'mine_upserted')"
        ),
    )
    .await
    .expect("own-row UPSERT must apply");

    run_as(
        &server,
        user,
        &pw,
        &format!(
            "INSERT INTO col_takeover_sql (id, owner, note) \
             VALUES ('r_mine', '{user}', 'mine_conflict') \
             ON CONFLICT (id) DO UPDATE SET owner = EXCLUDED.owner, note = EXCLUDED.note"
        ),
    )
    .await
    .expect("own-row ON CONFLICT DO UPDATE must apply");

    run_as(
        &server,
        user,
        &pw,
        &format!(
            "UPSERT INTO col_takeover_sql (id, owner, note) \
             VALUES ('r_fresh', '{user}', 'fresh_row')"
        ),
    )
    .await
    .expect("new-key UPSERT must apply");

    assert_eq!(
        stored(&server, "col_takeover_sql").await,
        vec![
            vec![
                "r_fresh".to_string(),
                user.to_string(),
                "fresh_row".to_string()
            ],
            vec![
                "r_mine".to_string(),
                user.to_string(),
                "mine_conflict".to_string()
            ],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_update_pk_swap_and_txn_upsert_cannot_take_over_another_owners_row() {
    let server = TestServer::start().await;
    let user = "col_takeover_upd_user";
    let pw = test_secret(user);
    seed(&server, "col_takeover_upd", user, &pw).await;
    write_policy(&server, "col_takeover_upd_owner", "col_takeover_upd").await;

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            &format!(
                "UPDATE col_takeover_upd SET owner = '{user}', note = 'hijacked' \
                 WHERE id = 'r_theirs'"
            ),
        )
        .await,
        "UPDATE taking over another owner's row",
    );

    assert_rls_denied(
        run_as(
            &server,
            user,
            &pw,
            "UPDATE col_takeover_upd SET id = 'r_theirs', note = 'hijacked' \
             WHERE id = 'r_mine'",
        )
        .await,
        "PK-swap UPDATE displacing another owner's row",
    );

    // Explicitly stage an UPSERT takeover inside a SQL transaction and confirm
    // it fails at statement time without mutating stored rows.
    let (client, handle) = server
        .connect_as(user, &pw)
        .await
        .expect("connect transactional user");
    client.simple_query("BEGIN").await.expect("begin");
    let tx_err = client
        .simple_query(&format!(
            "UPSERT INTO col_takeover_upd (id, owner, note) \
             VALUES ('r_theirs', '{user}', 'tx_hijacked')"
        ))
        .await
        .map(|_| ())
        .map_err(|e| {
            e.as_db_error()
                .map(|db| db.message().to_string())
                .unwrap_or_else(|| e.to_string())
        });
    assert_rls_denied(
        tx_err,
        "in-transaction UPSERT targeting another owner's row",
    );
    let _ = client.simple_query("ROLLBACK").await;
    drop(client);
    handle.abort();

    assert_eq!(
        stored(&server, "col_takeover_upd").await,
        vec![
            vec!["r_mine".to_string(), user.to_string(), "before".to_string()],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ]
    );

    run_as(
        &server,
        user,
        &pw,
        "UPDATE col_takeover_upd SET note = 'mine_updated' WHERE id = 'r_mine'",
    )
    .await
    .expect("own-row UPDATE must apply");

    assert_eq!(
        stored(&server, "col_takeover_upd").await,
        vec![
            vec![
                "r_mine".to_string(),
                user.to_string(),
                "mine_updated".to_string()
            ],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_columnar_insert_cannot_take_over_another_owners_row() {
    let server = TestServer::start().await;
    let user = "col_takeover_nat_user";
    let pw = test_secret(user);
    seed(&server, "col_takeover_nat", user, &pw).await;
    write_policy(&server, "col_takeover_nat_owner", "col_takeover_nat").await;

    let mut native = open_trust_session(server.native_port, user).await;

    let single_takeover = serde_json::json!([
        {"id": "r_theirs", "owner": user, "note": "native_hijack"}
    ]);
    let resp = send_request(
        &mut native,
        10,
        OpCode::ColumnarInsert,
        TextFields {
            collection: Some("col_takeover_nat".to_string()),
            payload: Some(single_takeover.to_string().into_bytes()),
            format: Some("json".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(resp.status, ResponseStatus::Error, "{resp:?}");
    let msg = resp
        .error
        .as_ref()
        .map(|e| e.message.as_str())
        .unwrap_or_default();
    assert!(
        msg.contains("RLS"),
        "native ColumnarInsert takeover must fail with RLS: {msg}"
    );

    let mixed_batch = serde_json::json!([
        {"id": "r_native_new", "owner": user, "note": "new"},
        {"id": "r_theirs", "owner": user, "note": "native_hijack"}
    ]);
    let mixed_resp = send_request(
        &mut native,
        11,
        OpCode::ColumnarInsert,
        TextFields {
            collection: Some("col_takeover_nat".to_string()),
            payload: Some(mixed_batch.to_string().into_bytes()),
            format: Some("json".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(mixed_resp.status, ResponseStatus::Error, "{mixed_resp:?}");
    let mixed_msg = mixed_resp
        .error
        .as_ref()
        .map(|e| e.message.as_str())
        .unwrap_or_default();
    assert!(
        mixed_msg.contains("RLS"),
        "mixed native ColumnarInsert batch must fail with RLS: {mixed_msg}"
    );

    assert_eq!(
        stored(&server, "col_takeover_nat").await,
        vec![
            vec!["r_mine".to_string(), user.to_string(), "before".to_string()],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ],
        "refused native inserts must apply nothing"
    );

    let allowed_batch = serde_json::json!([
        {"id": "r_mine", "owner": user, "note": "native_updated"},
        {"id": "r_native_new", "owner": user, "note": "native_created"}
    ]);
    let ok_resp = send_request(
        &mut native,
        12,
        OpCode::ColumnarInsert,
        TextFields {
            collection: Some("col_takeover_nat".to_string()),
            payload: Some(allowed_batch.to_string().into_bytes()),
            format: Some("json".to_string()),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(ok_resp.status, ResponseStatus::Ok, "{ok_resp:?}");

    assert_eq!(
        stored(&server, "col_takeover_nat").await,
        vec![
            vec![
                "r_mine".to_string(),
                user.to_string(),
                "native_updated".to_string()
            ],
            vec![
                "r_native_new".to_string(),
                user.to_string(),
                "native_created".to_string()
            ],
            vec![
                "r_theirs".to_string(),
                "alice".to_string(),
                "before".to_string()
            ],
        ]
    );
}
