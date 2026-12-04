// SPDX-License-Identifier: BUSL-1.1

//! Regression for GitHub issue #452: aggregate over a derived table or CTE
//! must honor inner `LIMIT`, `OFFSET`, `ORDER BY`, `DISTINCT`, `DISTINCT ON`,
//! window functions, and computed projections across Document (strict and
//! schemaless), Columnar, Key-Value, and Timeseries collections.

use crate::harness::TestServer;

#[derive(Clone, Copy)]
struct EngineCase {
    label: &'static str,
    create_suffix: &'static str,
    has_time_key: bool,
}

const ENGINES: [EngineCase; 5] = [
    EngineCase {
        label: "strict",
        create_suffix: "(id TEXT PRIMARY KEY, label TEXT) WITH (engine='document_strict')",
        has_time_key: false,
    },
    EngineCase {
        label: "schemaless",
        create_suffix: "(id TEXT PRIMARY KEY, label TEXT) WITH (engine='document_schemaless')",
        has_time_key: false,
    },
    EngineCase {
        label: "columnar",
        create_suffix: "COLUMNS (id TEXT, label TEXT) WITH (engine='columnar')",
        has_time_key: false,
    },
    EngineCase {
        label: "kv",
        create_suffix: "(id TEXT PRIMARY KEY, label TEXT) WITH (engine='kv')",
        has_time_key: false,
    },
    EngineCase {
        label: "timeseries",
        create_suffix: "COLUMNS (ts BIGINT TIME_KEY, id TEXT, label TEXT) WITH (engine='timeseries')",
        has_time_key: true,
    },
];

async fn seed_table(srv: &TestServer, name: &str, engine: EngineCase, rows: &[(&str, &str)]) {
    let ddl = format!("CREATE COLLECTION {name} {}", engine.create_suffix);
    srv.exec(&ddl)
        .await
        .unwrap_or_else(|e| panic!("{}: create {name}: {e}", engine.label));

    for (i, (id, label)) in rows.iter().enumerate() {
        let sql = if engine.has_time_key {
            let ts = 1_700_000_000_000_i64 + (i as i64) * 1000;
            format!("INSERT INTO {name} (ts, id, label) VALUES ({ts}, '{id}', '{label}')")
        } else {
            format!("INSERT INTO {name} (id, label) VALUES ('{id}', '{label}')")
        };
        srv.exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{}: insert {name}: {e}", engine.label));
    }
}

async fn query_one(srv: &TestServer, label: &str, sql: &str) -> String {
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{label}: `{sql}` failed: {e}"));
    assert_eq!(
        rows.len(),
        1,
        "{label}: `{sql}` expected 1 row, got {rows:?}"
    );
    assert_eq!(
        rows[0].len(),
        1,
        "{label}: `{sql}` expected 1 column, got {rows:?}"
    );
    rows[0][0].clone()
}

async fn verify_engine(srv: &TestServer, engine: EngineCase) {
    let tbl = format!("u12_{}", engine.label);
    let dup = format!("u12_dup_{}", engine.label);

    seed_table(srv, &tbl, engine, &[("p", "l1"), ("q", "l2"), ("r", "l3")]).await;
    seed_table(
        srv,
        &dup,
        engine,
        &[("p", "dup"), ("q", "dup"), ("r", "uniq")],
    )
    .await;

    // Derived table with LIMIT / OFFSET / ORDER BY / WHERE.
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} LIMIT 1) s"),
        )
        .await,
        "1",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} LIMIT 0) s"),
        )
        .await,
        "0",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} ORDER BY id LIMIT 1) s"),
        )
        .await,
        "1",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} LIMIT 1 OFFSET 2) s"),
        )
        .await,
        "1",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} OFFSET 2) s"),
        )
        .await,
        "1",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT min(id) FROM (SELECT id FROM {tbl} ORDER BY id OFFSET 1) s"),
        )
        .await,
        "q",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT max(id) FROM (SELECT id FROM {tbl} ORDER BY id LIMIT 1) s"),
        )
        .await,
        "p",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT min(id) FROM (SELECT id FROM {tbl} ORDER BY id DESC LIMIT 1) s"),
        )
        .await,
        "r",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT id FROM {tbl} WHERE id IN ('p','q') LIMIT 1) s"),
        )
        .await,
        "1",
    );

    // Outer GROUP BY over ordered+limited derived table.
    let grouped_sql = format!(
        "SELECT label, count(*) FROM (SELECT id, label FROM {tbl} ORDER BY id LIMIT 2) s \
         GROUP BY label ORDER BY label"
    );
    let grouped = srv
        .query_rows(&grouped_sql)
        .await
        .unwrap_or_else(|e| panic!("{}: `{grouped_sql}` failed: {e}", engine.label));
    assert_eq!(
        grouped,
        vec![
            vec!["l1".to_string(), "1".to_string()],
            vec!["l2".to_string(), "1".to_string()],
        ],
        "{}: unexpected GROUP BY result: {grouped:?}",
        engine.label,
    );

    // Inner DISTINCT and DISTINCT ON.
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("SELECT count(*) FROM (SELECT DISTINCT label FROM {dup}) s"),
        )
        .await,
        "2",
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!(
                "SELECT count(*) FROM (SELECT DISTINCT ON (label) id, label FROM {dup} \
                 ORDER BY label, id) s"
            ),
        )
        .await,
        "2",
    );

    // CTE (WITH) variants.
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("WITH s AS (SELECT id FROM {tbl} LIMIT 1) SELECT count(*) FROM s"),
        )
        .await,
        "1",
    );
    let cte_grouped_sql = format!(
        "WITH s AS (SELECT id, label FROM {tbl} ORDER BY id LIMIT 2) \
         SELECT label, count(*) FROM s GROUP BY label ORDER BY label"
    );
    let cte_grouped = srv
        .query_rows(&cte_grouped_sql)
        .await
        .unwrap_or_else(|e| panic!("{}: `{cte_grouped_sql}` failed: {e}", engine.label));
    assert_eq!(
        cte_grouped,
        vec![
            vec!["l1".to_string(), "1".to_string()],
            vec!["l2".to_string(), "1".to_string()],
        ],
        "{}: unexpected CTE GROUP BY result: {cte_grouped:?}",
        engine.label,
    );
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!("WITH s AS (SELECT DISTINCT label FROM {dup}) SELECT count(*) FROM s"),
        )
        .await,
        "2",
    );

    // Window function and computed projection inside derived table.
    assert_eq!(
        query_one(
            srv,
            engine.label,
            &format!(
                "SELECT count(*) FROM (SELECT id, row_number() OVER (ORDER BY id) AS rn \
                 FROM {tbl} LIMIT 2) s"
            ),
        )
        .await,
        "2",
    );
    let sum_text = query_one(
        srv,
        engine.label,
        &format!("SELECT sum(v) FROM (SELECT id, 10 AS v FROM {tbl} ORDER BY id LIMIT 2) s"),
    )
    .await;
    let sum_val: f64 = sum_text
        .parse()
        .unwrap_or_else(|e| panic!("{}: parse sum `{sum_text}`: {e}", engine.label));
    assert_eq!(
        sum_val, 20.0,
        "{}: expected sum=20, got {sum_text}",
        engine.label
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_over_derived_table_and_cte_honors_modifiers_on_all_engines() {
    let srv = TestServer::start().await;
    for engine in ENGINES {
        verify_engine(&srv, engine).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_over_derived_table_honors_limit_multicore() {
    let srv = TestServer::start_multicores(4).await;
    verify_engine(&srv, ENGINES[0]).await;
}
