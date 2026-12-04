// SPDX-License-Identifier: BUSL-1.1

//! A row-returning DSL statement announces, at Describe, the columns it later
//! returns. Each statement runs both ways: the simple protocol reports its
//! columns with its rows, and the extended protocol reports them at Parse. The
//! two lists must match, and the prepared statement must return rows of that
//! width. A statement the Describe resolver does not know answers `NoData` and
//! fails the first assertion here.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

/// Statements whose columns Describe declares. A statement with no row on the
/// seeded server still reports its columns: the simple protocol sends a
/// `RowDescription` before the rows.
const STATEMENTS: &[&str] = &[
    "SHOW USERS",
    "SHOW TENANTS",
    "SHOW ROLES",
    "SHOW SESSION",
    "SHOW COLLECTIONS",
    "SHOW AUDIT LOG",
    "SHOW GRANTS",
    "SHOW DELEGATIONS",
    "SHOW SESSIONS",
    "VERIFY AUDIT CHAIN",
    "SHOW STATS",
    "SHOW SERVER STATS",
    "SHOW METRICS",
    "SHOW MEMORY",
    "SHOW USAGE",
    "SHOW USAGE;",
    "SHOW USAGE FOR AUTH USER 'u1'",
    "SHOW QUOTA FOR AUTH USER 'u1'",
    "SHOW QUOTAS",
    "SHOW ORGS",
    "SHOW MY SCOPES",
    "SHOW SCOPES",
    "SHOW INDEXES",
    "DESCRIBE dd_collection",
    "SHOW VERSIONS OF dd_collection WHERE id = 'a'",
    "SHOW STORAGE FOR dd_collection",
    "SHOW COMPACTION STATUS",
    "SHOW CLUSTER",
    "SHOW RAFT GROUPS",
    "SHOW MIGRATIONS",
    "SHOW PEER HEALTH",
    "SHOW NODES",
    "SHOW RANGES",
    "SHOW ROUTING",
    "SHOW SCHEMA VERSION",
    "SHOW VECTOR MODELS",
    "SHOW SCHEDULES",
    "SHOW ALERTS",
    "SHOW CHANGE STREAMS",
    "SHOW TOPICS",
    "SHOW MATERIALIZED VIEWS",
    "SHOW CONTINUOUS AGGREGATES",
    "SHOW RETENTION POLICIES",
    "LIST API KEYS",
    "LIST AUTH KEYS",
    "SHOW AUTH USERS",
    "SHOW BLACKLIST",
    "SHOW PROCEDURES",
    "SHOW FUNCTIONS",
    "SHOW TYPEGUARDS",
    "SHOW CONSTRAINTS ON dd_collection",
    "SHOW CREDENTIALS",
    "SHOW OIDC PROVIDERS",
    "SHOW TRIGGERS",
    "SHOW SEQUENCES",
    "SHOW RLS POLICIES",
    "SHOW REDACTION POLICIES",
    "SHOW TYPES",
    "SHOW SYNONYM GROUPS",
    "SHOW PERMISSIONS",
    "GRAPH NEIGHBORS OF 'a' IN 'dd_collection'",
    "GRAPH TRAVERSE FROM 'a' DEPTH 2 IN 'dd_collection'",
    "GRAPH PATH FROM 'a' TO 'b' IN 'dd_collection'",
    "GRAPH ALGO PAGERANK ON 'dd_collection'",
    "SHOW GRAPH STATS",
    "SHOW GRAPH STATS VERBOSE",
    "SELECT RANK(dd_board, 'p1')",
    "SELECT SORTED_COUNT(dd_board)",
    "SELECT * FROM TOPK(dd_board, 10)",
    "SELECT KV_INCR('dd_counter', 'ctr', 0)",
    "SELECT KV_DECR('dd_counter', 'ctr', 0)",
    "SELECT * FROM RANGE(dd_board, 0, 100)",
    "SELECT KV_INCR_FLOAT('dd_score', 's', 0)",
    "SELECT KV_CAS('dd_swap', 'state', '', 'idle')",
    "SELECT KV_GETSET('dd_swap', 'tok', 'first')",
    "SELECT RATE_CHECK('dd_gate', 'u1', 5, 600)",
    "SELECT RATE_REMAINING('dd_gate', 'u1', 5, 600)",
    "SELECT RATE_RESET('dd_gate', 'u1')",
    "SELECT * FROM WEIGHTED_PICK('dd_wp', weight => 'w', count => 1)",
    "SELECT LAST_VALUES('dd_ts')",
    "SELECT LAST_VALUE('dd_ts', 0)",
    "VALIDATE TYPEGUARD ON dd_collection",
    "SHOW RESTORE POINTS",
    "SELECT TRANSFER('dd_acct', 'a', 'b', 'balance', 30)",
];

/// The SQLSTATE and message of a database error, or the client error text.
fn detail(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => format!("{} {}", db.code().code(), db.message()),
        None => e.to_string(),
    }
}

async fn seed(server: &TestServer) {
    for sql in [
        "CREATE COLLECTION dd_collection",
        "CREATE ROLE dd_role",
        "INSERT INTO dd_collection { id: 'a' }",
        "INSERT INTO dd_collection { id: 'b' }",
        "GRAPH INSERT EDGE IN 'dd_collection' FROM 'a' TO 'b' TYPE 'knows'",
        "CREATE COLLECTION dd_kv (id STRING PRIMARY KEY, score INT) WITH (engine='kv')",
        "INSERT INTO dd_kv { id: 'p1', score: 10 }",
        "CREATE SORTED INDEX dd_board ON dd_kv (score DESC) KEY id",
        "CREATE COLLECTION dd_counter (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        "INSERT INTO dd_counter (key, n) VALUES ('ctr', 5)",
        "CREATE COLLECTION dd_swap (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "CREATE COLLECTION dd_score (key TEXT PRIMARY KEY, score FLOAT) WITH (engine='kv')",
        "CREATE COLLECTION dd_wp (key TEXT PRIMARY KEY, w FLOAT) WITH (engine='kv')",
        "INSERT INTO dd_wp (key, w) VALUES ('x', 1.0)",
        "CREATE COLLECTION dd_acct (key TEXT PRIMARY KEY, balance INT) WITH (engine='kv')",
        "INSERT INTO dd_acct (key, balance) VALUES ('a', 100)",
        "INSERT INTO dd_acct (key, balance) VALUES ('b', 10)",
        "CREATE COLLECTION dd_ts (ts BIGINT TIME_KEY, host TEXT, value FLOAT) WITH (engine='timeseries')",
        "ALTER COLLECTION dd_ts SET LAST_VALUE_CACHE = TRUE",
        "INSERT INTO dd_ts (ts, host, value) VALUES (1000, 'a', 1.5)",
    ] {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// The column names the simple protocol announces for `sql`, and the number of
/// rows. `Err` carries the server's SQLSTATE and message.
async fn simple_shape(server: &TestServer, sql: &str) -> Result<(Vec<String>, usize), String> {
    let messages = server
        .client
        .simple_query(sql)
        .await
        .map_err(|e| detail(&e))?;
    let mut names: Option<Vec<String>> = None;
    let mut rows = 0;
    for message in messages {
        match message {
            SimpleQueryMessage::RowDescription(columns) => {
                names = Some(columns.iter().map(|c| c.name().to_string()).collect());
            }
            SimpleQueryMessage::Row(_) => rows += 1,
            _ => {}
        }
    }
    names
        .map(|names| (names, rows))
        .ok_or_else(|| "the simple protocol sent no RowDescription".to_string())
}

/// One statement, both protocols. Returns the disagreements found.
async fn compare(server: &TestServer, sql: &str) -> Vec<String> {
    let (returned, row_count) = match simple_shape(server, sql).await {
        Ok(shape) => shape,
        Err(e) => return vec![format!("{sql}: simple protocol: {e}")],
    };
    let statement = match server.client.prepare(sql).await {
        Ok(statement) => statement,
        Err(e) => return vec![format!("{sql}: prepare: {}", detail(&e))],
    };
    let announced: Vec<String> = statement
        .columns()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    if announced != returned {
        return vec![format!(
            "{sql}: Describe announced {announced:?}, the rows carry {returned:?}"
        )];
    }
    match server.client.query(&statement, &[]).await {
        Err(e) => vec![format!("{sql}: execute: {}", detail(&e))],
        Ok(rows) if rows.len() != row_count => vec![format!(
            "{sql}: {} rows over Bind and Execute, {row_count} over the simple protocol",
            rows.len()
        )],
        Ok(rows) if rows.iter().any(|row| row.len() != returned.len()) => {
            vec![format!(
                "{sql}: a row is not {} columns wide",
                returned.len()
            )]
        }
        Ok(_) => Vec::new(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_announces_the_columns_a_statement_returns() {
    let server = TestServer::start().await;
    seed(&server).await;

    let mut problems = Vec::new();
    for sql in STATEMENTS {
        problems.extend(compare(&server, sql).await);
    }
    assert!(problems.is_empty(), "\n{}", problems.join("\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn describe_announces_columns_for_bare_show_quota() {
    let server = TestServer::start().await;
    let expected = [
        "scope",
        "max_tokens",
        "used_tokens",
        "remaining",
        "pct_used",
        "enforcement",
        "exceeded",
    ];
    for sql in ["SHOW QUOTA", "SHOW QUOTA;"] {
        let statement = server
            .client
            .prepare(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: prepare failed: {}", detail(&e)));
        let announced: Vec<&str> = statement.columns().iter().map(|c| c.name()).collect();
        assert_eq!(announced, expected, "{sql}");
        let err = server
            .client
            .simple_query(sql)
            .await
            .expect_err("bare SHOW QUOTA execution still requires FOR target");
        assert_eq!(
            err.as_db_error().map(|db| db.code().code()),
            Some("42601"),
            "{sql}: {err}"
        );
    }
}
