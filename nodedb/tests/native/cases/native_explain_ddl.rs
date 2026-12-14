// SPDX-License-Identifier: BUSL-1.1

//! Native-protocol single-statement and batch dispatch for DDL `EXPLAIN`
//! commands (`EXPLAIN TIERS`, `EXPLAIN PERMISSION`, `EXPLAIN SCOPE`).

use nodedb_test_support::native_harness::{NativeTestServer, do_handshake, send_sql};
use nodedb_types::protocol::HelloFrame;
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::value::Value;

async fn seed_tiers_and_scope(server: &NativeTestServer) -> String {
    let (mut stream, _) = do_handshake(server.addr, &HelloFrame::current())
        .await
        .expect("handshake");

    let user_id = server
        .shared
        .credentials
        .get_user("nodedb")
        .expect("bootstrapped nodedb user")
        .user_id
        .to_string();

    for (seq, sql) in [
        (
            1_u64,
            "CREATE COLLECTION tier_native (ts BIGINT TIME_KEY, host TEXT, v FLOAT) \
             WITH (engine='timeseries')",
        ),
        (
            2,
            "CREATE RETENTION POLICY tier_native_policy ON tier_native (\
             RAW RETAIN '1 day', \
             DOWNSAMPLE TO '1 minute' AGGREGATE (SUM(v), MIN(v), MAX(v), COUNT(*)) \
             RETAIN 'forever')",
        ),
        (
            3,
            "ALTER RETENTION POLICY tier_native_policy ON tier_native SET AUTO_TIER = TRUE",
        ),
        (4, "DEFINE SCOPE 'tier_read' AS READ ON tier_native"),
    ] {
        let resp = send_sql(&mut stream, seq, sql).await;
        assert_eq!(
            resp.status,
            ResponseStatus::Ok,
            "setup failed for {sql}: {resp:?}"
        );
    }

    let grant = send_sql(
        &mut stream,
        5,
        &format!("GRANT SCOPE 'tier_read' TO USER '{user_id}'"),
    )
    .await;
    assert_eq!(grant.status, ResponseStatus::Ok, "GRANT SCOPE: {grant:?}");

    user_id
}

fn contains_string(rows: Option<&Vec<Vec<Value>>>, needle: &str) -> bool {
    rows.is_some_and(|rows| {
        rows.iter().any(|row| {
            row.iter()
                .any(|cell| matches!(cell, Value::String(text) if text.contains(needle)))
        })
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_single_explain_tiers_permission_and_scope() {
    let server = NativeTestServer::start().await;
    let user_id = seed_tiers_and_scope(&server).await;
    let (mut stream, _) = do_handshake(server.addr, &HelloFrame::current())
        .await
        .expect("handshake");

    for (seq, sql) in [
        (1_u64, "EXPLAIN TIERS ON tier_native RANGE 0 120000"),
        (2, "explain tiers on tier_native range 0 120000"),
    ] {
        let tiers = send_sql(&mut stream, seq, sql).await;
        assert_eq!(tiers.status, ResponseStatus::Ok, "{sql}: {tiers:?}");
        assert_eq!(tiers.columns.as_deref(), Some(&["plan".to_string()][..]));
        assert!(
            contains_string(tiers.rows.as_ref(), "tier_native_policy"),
            "{sql} must return tier selection plan: {tiers:?}"
        );
    }

    for (seq, sql) in [
        (
            3_u64,
            "EXPLAIN PERMISSION READ ON tier_native FOR AUTH USER 'nodedb'",
        ),
        (
            4,
            "explain permission READ ON tier_native FOR AUTH USER 'nodedb'",
        ),
    ] {
        let perm = send_sql(&mut stream, seq, sql).await;
        assert_eq!(perm.status, ResponseStatus::Ok, "{sql}: {perm:?}");
        assert_eq!(
            perm.columns.as_deref(),
            Some(
                &[
                    "check".to_string(),
                    "result".to_string(),
                    "source".to_string()
                ][..]
            )
        );
        assert!(
            contains_string(perm.rows.as_ref(), "FINAL"),
            "{sql} must return FINAL row: {perm:?}"
        );
    }

    let upper_scope = format!("EXPLAIN SCOPE FOR AUTH USER '{user_id}'");
    let lower_scope = format!("explain scope for auth user '{user_id}'");
    for (seq, sql) in [(5_u64, upper_scope.as_str()), (6, lower_scope.as_str())] {
        let scope = send_sql(&mut stream, seq, sql).await;
        assert_eq!(scope.status, ResponseStatus::Ok, "{sql}: {scope:?}");
        assert_eq!(
            scope.columns.as_deref(),
            Some(
                &[
                    "scope".to_string(),
                    "source".to_string(),
                    "resolved_grants".to_string(),
                ][..]
            )
        );
        assert!(
            contains_string(scope.rows.as_ref(), "tier_read"),
            "{sql} must return granted scope: {scope:?}"
        );
    }

    drop(stream);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_batch_explain_tiers_permission_and_scope() {
    let server = NativeTestServer::start().await;
    let user_id = seed_tiers_and_scope(&server).await;
    let (mut stream, _) = do_handshake(server.addr, &HelloFrame::current())
        .await
        .expect("handshake");

    // Session-bound batches route through `execute_native_session_batch`.
    let session_tiers = send_sql(
        &mut stream,
        1,
        "SET timezone = 'UTC'; EXPLAIN TIERS ON tier_native RANGE 0 120000",
    )
    .await;
    assert_eq!(
        session_tiers.status,
        ResponseStatus::Ok,
        "{session_tiers:?}"
    );
    assert_eq!(
        session_tiers.columns.as_deref(),
        Some(&["plan".to_string()][..])
    );
    assert!(
        contains_string(session_tiers.rows.as_ref(), "tier_native_policy"),
        "session batch EXPLAIN TIERS: {session_tiers:?}"
    );

    let session_perm = send_sql(
        &mut stream,
        2,
        "SET timezone = 'UTC'; EXPLAIN PERMISSION READ ON tier_native FOR AUTH USER 'nodedb'",
    )
    .await;
    assert_eq!(session_perm.status, ResponseStatus::Ok, "{session_perm:?}");
    assert_eq!(
        session_perm.columns.as_deref(),
        Some(
            &[
                "check".to_string(),
                "result".to_string(),
                "source".to_string()
            ][..]
        )
    );
    assert!(
        contains_string(session_perm.rows.as_ref(), "FINAL"),
        "session batch EXPLAIN PERMISSION: {session_perm:?}"
    );

    let session_scope = send_sql(
        &mut stream,
        3,
        &format!("SET timezone = 'UTC'; EXPLAIN SCOPE FOR AUTH USER '{user_id}'"),
    )
    .await;
    assert_eq!(
        session_scope.status,
        ResponseStatus::Ok,
        "{session_scope:?}"
    );
    assert_eq!(
        session_scope.columns.as_deref(),
        Some(
            &[
                "scope".to_string(),
                "source".to_string(),
                "resolved_grants".to_string(),
            ][..]
        )
    );
    assert!(
        contains_string(session_scope.rows.as_ref(), "tier_read"),
        "session batch EXPLAIN SCOPE: {session_scope:?}"
    );

    // Non-session batches route through `run_multi_statement_txn` when
    // `is_native_session_stmt` exempts every DDL EXPLAIN form.
    let multi_tiers = send_sql(
        &mut stream,
        4,
        "EXPLAIN TIERS ON tier_native RANGE 0 120000; \
         EXPLAIN TIERS ON tier_native RANGE 0 120000",
    )
    .await;
    assert_eq!(multi_tiers.status, ResponseStatus::Ok, "{multi_tiers:?}");
    assert_eq!(
        multi_tiers.columns.as_deref(),
        Some(&["plan".to_string()][..])
    );
    assert!(
        contains_string(multi_tiers.rows.as_ref(), "tier_native_policy"),
        "multi-statement EXPLAIN TIERS: {multi_tiers:?}"
    );

    let multi_perm = send_sql(
        &mut stream,
        5,
        "EXPLAIN PERMISSION READ ON tier_native FOR AUTH USER 'nodedb'; \
         EXPLAIN PERMISSION READ ON tier_native FOR AUTH USER 'nodedb'",
    )
    .await;
    assert_eq!(multi_perm.status, ResponseStatus::Ok, "{multi_perm:?}");
    assert_eq!(
        multi_perm.columns.as_deref(),
        Some(
            &[
                "check".to_string(),
                "result".to_string(),
                "source".to_string()
            ][..]
        )
    );
    assert!(
        contains_string(multi_perm.rows.as_ref(), "FINAL"),
        "multi-statement EXPLAIN PERMISSION: {multi_perm:?}"
    );

    let multi_scope = send_sql(
        &mut stream,
        6,
        &format!(
            "EXPLAIN SCOPE FOR AUTH USER '{user_id}'; \
             EXPLAIN SCOPE FOR AUTH USER '{user_id}'"
        ),
    )
    .await;
    assert_eq!(multi_scope.status, ResponseStatus::Ok, "{multi_scope:?}");
    assert_eq!(
        multi_scope.columns.as_deref(),
        Some(
            &[
                "scope".to_string(),
                "source".to_string(),
                "resolved_grants".to_string(),
            ][..]
        )
    );
    assert_eq!(
        multi_scope.rows.as_ref().map(Vec::len),
        Some(2),
        "multi-statement EXPLAIN SCOPE must return rows from both statements: {multi_scope:?}"
    );

    drop(stream);
    server.shutdown().await;
}
