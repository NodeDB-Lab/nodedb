// SPDX-License-Identifier: BUSL-1.1

//! A redacted column is masked under every name the statement gives it.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

const PASSWORD: &str = "redact-rename-secret-1";

/// The stored value the policy protects.
const SSN: &str = "123-45-6789";

/// Statements that return `ssn` under another name, over `{c}`.
const RENAMED: [&str; 10] = [
    "SELECT ssn AS s FROM {c}",
    "SELECT ssn AS s FROM {c} ORDER BY name",
    "SELECT ssn AS a, ssn AS b FROM {c}",
    "SELECT ssn AS s, row_number() OVER (ORDER BY name) AS r FROM {c}",
    "SELECT a.ssn AS s FROM {c} a JOIN {c} b ON a.name = b.name",
    "SELECT s FROM (SELECT ssn AS s FROM {c}) u",
    "SELECT t.k FROM (SELECT s AS k FROM (SELECT ssn AS s FROM {c}) u) t",
    "SELECT u.s, b.name FROM (SELECT name, ssn AS s FROM {c}) u JOIN {c} b ON u.name = b.name",
    "SELECT name, (SELECT ssn AS s FROM {c} LIMIT 1) AS q FROM {c}",
    "SELECT name FROM {c} UNION ALL SELECT ssn AS s FROM {c}",
];

async fn text_of(client: &tokio_postgres::Client, sql: &str) -> Vec<Vec<String>> {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                (0..row.len())
                    .map(|i| row.get(i).unwrap_or("NULL").to_string())
                    .collect(),
            ),
            _ => None,
        })
        .collect()
}

async fn assert_masked_under_every_name(ddl: &str, collection: &str, insert: &str) {
    let srv = TestServer::start().await;
    let user = format!("{collection}_reader");
    for sql in [
        ddl.to_string(),
        insert.to_string(),
        format!("CREATE USER {user} PASSWORD '{PASSWORD}'"),
        format!("GRANT ROLE readwrite TO {user}"),
        format!(
            "CREATE REDACTION POLICY {collection}_mask ON {collection} FOR ROLE readwrite \
             (ssn MASK '***')"
        ),
    ] {
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let (client, handle) = srv
        .connect_as(&user, PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect as {user}: {e}"));

    for template in RENAMED {
        let sql = template.replace("{c}", collection);
        let cells: Vec<String> = text_of(&client, &sql).await.concat();
        assert!(
            !cells.iter().any(|cell| cell == SSN),
            "{sql}: the stored value is returned: {cells:?}"
        );
        assert!(
            cells.iter().any(|cell| cell == "***"),
            "{sql}: the mask is missing: {cells:?}"
        );
    }

    // The rule covers one column. A rename of another column stays readable.
    let sql = format!("SELECT name AS n, ssn AS s FROM {collection}");
    assert_eq!(text_of(&client, &sql).await, [["ali", "***"]], "{sql}");

    // The stored value never reaches the row under a swapped name.
    let sql = format!("SELECT ssn AS name, name AS ssn FROM {collection}");
    let cells = text_of(&client, &sql).await.concat();
    assert!(!cells.iter().any(|cell| cell == SSN), "{sql}: {cells:?}");

    // A DISTINCT compares stored values, so it is refused under any name.
    let sql = format!("SELECT DISTINCT ssn AS s FROM {collection}");
    let error = client
        .simple_query(&sql)
        .await
        .expect_err("a DISTINCT over a redacted column must be refused");
    assert_eq!(
        error.as_db_error().map(|db| db.code().code()),
        Some("42501"),
        "{sql}: {error:?}"
    );

    handle.abort();
}

macro_rules! engine_test {
    ($name:ident, $collection:literal, $ddl:literal, $insert:literal) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn $name() {
            assert_masked_under_every_name($ddl, $collection, $insert).await;
        }
    };
}

engine_test!(
    strict_document_masks_a_renamed_column,
    "rn_strict",
    "CREATE COLLECTION rn_strict (id TEXT PRIMARY KEY, name TEXT, ssn TEXT) \
     WITH (engine='document_strict')",
    "INSERT INTO rn_strict (id, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
);
engine_test!(
    schemaless_document_masks_a_renamed_column,
    "rn_doc",
    "CREATE COLLECTION rn_doc (id TEXT PRIMARY KEY, name TEXT, ssn TEXT) \
     WITH (engine='document_schemaless')",
    "INSERT INTO rn_doc (id, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
);
engine_test!(
    columnar_masks_a_renamed_column,
    "rn_col",
    "CREATE COLLECTION rn_col (id TEXT PRIMARY KEY, name TEXT, ssn TEXT) \
     WITH (engine='columnar')",
    "INSERT INTO rn_col (id, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
);
engine_test!(
    kv_masks_a_renamed_column,
    "rn_kv",
    "CREATE COLLECTION rn_kv (key TEXT PRIMARY KEY, name TEXT, ssn TEXT) WITH (engine='kv')",
    "INSERT INTO rn_kv (key, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
);
engine_test!(
    spatial_masks_a_renamed_column,
    "rn_geo",
    "CREATE COLLECTION rn_geo (id TEXT PRIMARY KEY, name TEXT, ssn TEXT, \
     loc GEOMETRY SPATIAL_INDEX) WITH (engine='spatial')",
    "INSERT INTO rn_geo (id, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
);
engine_test!(
    timeseries_masks_a_renamed_column,
    "rn_ts",
    "CREATE COLLECTION rn_ts (ts BIGINT TIME_KEY, name TEXT, ssn TEXT) \
     WITH (engine='timeseries')",
    "INSERT INTO rn_ts (ts, name, ssn) VALUES (1000, 'ali', '123-45-6789')"
);
