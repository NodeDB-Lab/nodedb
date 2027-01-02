// SPDX-License-Identifier: BUSL-1.1

//! A redacted column is masked under every name the statement gives it.

use tokio_postgres::SimpleQueryMessage;

use crate::harness::TestServer;

const PASSWORD: &str = "redact-rename-secret-1";

/// The stored value the policy protects.
const SSN: &str = "123-45-6789";

/// Statements that return `ssn` under another name, over `{c}`.
const RENAMED: [&str; 19] = [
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
    "SELECT * FROM (SELECT *, ssn AS m FROM {c}) d",
    "SELECT d.m, d.name FROM (SELECT *, ssn AS m FROM {c}) d",
    "SELECT x.m FROM (SELECT * FROM (SELECT *, ssn AS m FROM {c}) d) x",
    "SELECT d.* FROM (SELECT b.name AS w, t.* FROM {c} t JOIN {c} b ON t.name = b.name) d",
    "SELECT d.* FROM {c} x LEFT JOIN \
     (SELECT t.*, b.name AS w FROM {c} t JOIN {c} b ON t.name = b.name) d ON 1 = 1",
    "WITH d AS (SELECT t.*, b.name AS w FROM {c} t JOIN {c} b ON t.name = b.name) \
     SELECT d.* FROM {c} x CROSS JOIN d",
    "SELECT o.* FROM {c} y CROSS JOIN (SELECT d.*, x.name AS v FROM {c} x CROSS JOIN \
     (SELECT t.*, b.name AS w FROM {c} t JOIN {c} b ON t.name = b.name) d) o",
    "SELECT x.*, y.name AS v FROM (SELECT * FROM {c} t JOIN {c} b ON t.name = b.name) x \
     CROSS JOIN {c} y",
    "SELECT x.* FROM {c} y, LATERAL (SELECT * FROM {c} t JOIN {c} b ON t.name = b.name) x",
];

/// A star over a self-join under two more relations. A tail that lists the
/// renamed column is refused, and rows that hold undeclared fields are masked.
const NESTED_STAR: &str = "SELECT x.*, y.name AS v FROM (SELECT q.*, 1 AS z FROM \
     (SELECT * FROM {c} t JOIN {c} b ON t.name = b.name) q) x CROSS JOIN {c} y";

/// Statements that aggregate `ssn` under another name, over `{c}`.
const AGGREGATED: [&str; 6] = [
    "SELECT max(d.m) FROM (SELECT *, ssn AS m FROM {c}) d",
    "SELECT max(s) FROM (SELECT ssn AS s FROM {c}) z",
    "SELECT count(DISTINCT s) FROM (SELECT ssn AS s FROM {c}) z",
    "SELECT name, max(s) AS m FROM (SELECT name, ssn AS s FROM {c}) z GROUP BY name",
    "WITH w AS (SELECT ssn AS s FROM {c}) SELECT min(s) FROM w",
    "SELECT max(z.s) FROM (SELECT name, ssn AS s FROM {c}) z JOIN {c} b ON z.name = b.name",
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

    let sql = NESTED_STAR.replace("{c}", collection);
    match client.simple_query(&sql).await {
        Ok(_) => {
            let cells: Vec<String> = text_of(&client, &sql).await.concat();
            assert!(!cells.iter().any(|cell| cell == SSN), "{sql}: {cells:?}");
            assert!(cells.iter().any(|cell| cell == "***"), "{sql}: {cells:?}");
        }
        Err(error) => assert_eq!(
            error.code().map(|code| code.code()),
            Some("42501"),
            "{sql}: {error:?}"
        ),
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

    // An aggregate reads stored values, so it is refused under any name.
    for template in AGGREGATED {
        let sql = template.replace("{c}", collection);
        let error = client
            .simple_query(&sql)
            .await
            .expect_err("an aggregate over a redacted column must be refused");
        assert_eq!(
            error.as_db_error().map(|db| db.code().code()),
            Some("42501"),
            "{sql}: {error:?}"
        );
    }

    // An aggregate over another column of the same derived table answers.
    let sql = format!("SELECT max(n) FROM (SELECT name AS n, ssn AS s FROM {collection}) z");
    assert_eq!(text_of(&client, &sql).await, [["ali"]], "{sql}");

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
    a_collection_with_no_declared_column_masks_a_renamed_column,
    "rn_open",
    "CREATE COLLECTION rn_open",
    "INSERT INTO rn_open (id, name, ssn) VALUES ('1', 'ali', '123-45-6789')"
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

/// A policy on one side of a join leaves the other side's column of the same
/// output name readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renamed_column_masks_only_its_own_side_of_a_join() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION rn_u (id TEXT PRIMARY KEY, ssn TEXT) WITH (engine='document_strict')"
            .to_string(),
        "CREATE COLLECTION rn_b (id TEXT PRIMARY KEY, s TEXT) WITH (engine='document_strict')"
            .to_string(),
        "INSERT INTO rn_u (id, ssn) VALUES ('1', '123-45-6789')".to_string(),
        "INSERT INTO rn_b (id, s) VALUES ('1', 'open')".to_string(),
        format!("CREATE USER rn_side_reader PASSWORD '{PASSWORD}'"),
        "GRANT ROLE readwrite TO rn_side_reader".to_string(),
        "CREATE REDACTION POLICY rn_u_mask ON rn_u FOR ROLE readwrite (ssn MASK '***')".to_string(),
    ] {
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let (client, handle) = srv
        .connect_as("rn_side_reader", PASSWORD)
        .await
        .unwrap_or_else(|e| panic!("connect: {e}"));
    let sql = "SELECT u.ssn AS s, b.s AS t FROM rn_u u JOIN rn_b b ON u.id = b.id";
    assert_eq!(text_of(&client, sql).await, [["***", "open"]], "{sql}");
    handle.abort();
}

/// A star over a derived join of two relations that share the ruled name masks
/// the ruled relation's column, and a second outer join does not reveal a
/// renamed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_derived_join_star_masks_the_ruled_side() {
    for (ddl, open) in [
        (" (id TEXT PRIMARY KEY, g TEXT, ssn TEXT)", false),
        ("", true),
    ] {
        let srv = TestServer::start().await;
        let with = if open {
            ""
        } else {
            " WITH (engine='document_strict')"
        };
        for sql in [
            format!("CREATE COLLECTION dj_t{ddl}{with}"),
            format!("CREATE COLLECTION dj_r{ddl}{with}"),
            format!("INSERT INTO dj_t (id, g, ssn) VALUES ('1', 'x', '{SSN}')"),
            "INSERT INTO dj_r (id, g, ssn) VALUES ('7', 'x', 'open')".to_string(),
            format!("CREATE USER dj_reader PASSWORD '{PASSWORD}'"),
            "GRANT ROLE readwrite TO dj_reader".to_string(),
            "CREATE REDACTION POLICY dj_mask ON dj_t FOR ROLE readwrite (ssn MASK '***')"
                .to_string(),
        ] {
            srv.exec(&sql)
                .await
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        let (client, handle) = srv
            .connect_as("dj_reader", PASSWORD)
            .await
            .unwrap_or_else(|e| panic!("connect as dj_reader: {e}"));

        let sql = "SELECT * FROM (SELECT * FROM dj_t t JOIN dj_r r ON r.g = t.g) q";
        let cells = text_of(&client, sql).await.concat();
        assert!(!cells.iter().any(|cell| cell == SSN), "{sql}: {cells:?}");
        assert!(cells.iter().any(|cell| cell == "***"), "{sql}: {cells:?}");
        assert!(cells.iter().any(|cell| cell == "open"), "{sql}: {cells:?}");

        for join in ["JOIN", "LEFT JOIN"] {
            let sql = format!(
                "SELECT o.* FROM (SELECT * FROM (SELECT id AS k, ssn AS m FROM dj_t) d \
                 {join} dj_r u ON 1 = 1) o {join} dj_r z ON 1 = 1"
            );
            let cells = text_of(&client, &sql).await.concat();
            assert!(!cells.iter().any(|cell| cell == SSN), "{sql}: {cells:?}");
            assert!(cells.iter().any(|cell| cell == "***"), "{sql}: {cells:?}");
        }
        handle.abort();
    }
}
