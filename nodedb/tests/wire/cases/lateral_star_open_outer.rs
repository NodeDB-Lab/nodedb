// SPDX-License-Identifier: BUSL-1.1

//! A star over a LATERAL join whose outer relation accepts undeclared
//! columns.
//!
//! Such a star reads its columns from the rows. The join's rows carry every
//! stored inner field, and the lateral relation exposes only its inner SELECT
//! list. No reader sees `secret`, which no query here selects.

use crate::harness::TestServer;

/// The engines an equality LATERAL reads its inner side from, as
/// `(collection, DDL tail)`.
const EQUALITY_ENGINES: [(&str, &str); 6] = [
    (
        "lso_strict",
        "(id TEXT PRIMARY KEY, k TEXT, v INT, secret TEXT) WITH (engine='document_strict')",
    ),
    ("lso_schemaless", "WITH (engine='document_schemaless')"),
    (
        "lso_kv",
        "(id TEXT PRIMARY KEY, k TEXT, v INT, secret TEXT) WITH (engine='kv')",
    ),
    (
        "lso_columnar",
        "(id TEXT PRIMARY KEY, k TEXT, v INT, secret TEXT) WITH (engine='columnar')",
    ),
    (
        "lso_spatial",
        "(id TEXT PRIMARY KEY, geom GEOMETRY SPATIAL_INDEX, k TEXT, v INT, secret TEXT) \
         WITH (engine='spatial')",
    ),
    (
        "lso_timeseries",
        "(ts TIMESTAMP TIME_KEY, id TEXT, k TEXT, v INT, secret TEXT) \
         WITH (engine='timeseries')",
    ),
];

/// The document engines, which a top-k or loop LATERAL reads too.
const DOCUMENT_ENGINES: usize = 2;

async fn run(srv: &TestServer, sql: &str) {
    srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The open relation `lso_outer` with one row, and `inner` with two rows
/// that share `v`.
async fn seed(srv: &TestServer, inner: &str, tail: &str) {
    run(srv, "CREATE COLLECTION lso_outer").await;
    run(srv, "INSERT INTO lso_outer (id, k) VALUES ('o1', 'x')").await;
    run(srv, &format!("CREATE COLLECTION {inner} {tail}")).await;
    for (n, id) in ["r1", "r2"].iter().enumerate() {
        let (columns, values) = match inner {
            "lso_spatial" => ("geom, ", "ST_Point(1.0, 1.0), ".to_string()),
            "lso_timeseries" => ("ts, ", format!("'2024-01-01T00:00:0{n}Z', ")),
            _ => ("", String::new()),
        };
        run(
            srv,
            &format!(
                "INSERT INTO {inner} ({columns}id, k, v, secret) \
                 VALUES ({values}'{id}', 'x', 7, 'S{n}')"
            ),
        )
        .await;
    }
}

/// The columns and rows `sql` answers with.
async fn answer(srv: &TestServer, sql: &str) -> (Vec<String>, Vec<Vec<String>>) {
    let columns = srv
        .query_column_names(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let rows = srv
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    (columns, rows)
}

/// `lateral` selects `v AS w` and `v + 1 AS y` from two rows of `v = 7`.
async fn a_star_lists_the_inner_select_list(srv: &TestServer, lateral: &str) {
    let row = |cells: &[&str]| cells.iter().map(|c| c.to_string()).collect::<Vec<_>>();
    let from = format!("FROM lso_outer o, {lateral}");
    for (list, columns, cells, count) in [
        (
            "*",
            &["id", "k", "w", "y"][..],
            &["o1", "x", "7", "8"][..],
            2,
        ),
        ("l.*", &["w", "y"], &["7", "8"], 2),
        ("l.*, o.id", &["w", "y", "id"], &["7", "8", "o1"], 2),
        // DISTINCT compares the exposed columns. A hidden `secret` keeps two.
        (
            "DISTINCT *",
            &["id", "k", "w", "y"],
            &["o1", "x", "7", "8"],
            1,
        ),
        ("DISTINCT l.*", &["w", "y"], &["7", "8"], 1),
    ] {
        let sql = format!("SELECT {list} {from}");
        let (found_columns, found_rows) = answer(srv, &sql).await;
        assert_eq!(found_columns, columns, "{sql}");
        assert_eq!(found_rows, vec![row(cells); count], "{sql}");
    }
}

/// The mutation that turns this red: `NarrowedLaterals::read_from_rows`
/// returns false. The star then lists `l.id`, `l.k`, `l.secret` and `l.v`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_equality_lateral_star_hides_unselected_columns_on_every_engine() {
    for (inner, tail) in EQUALITY_ENGINES {
        let srv = TestServer::start().await;
        seed(&srv, inner, tail).await;
        a_star_lists_the_inner_select_list(
            &srv,
            &format!("LATERAL (SELECT i.v AS w, i.v + 1 AS y FROM {inner} i WHERE i.k = o.k) l"),
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_loop_and_a_top_k_lateral_star_hide_unselected_columns() {
    for (inner, tail) in &EQUALITY_ENGINES[..DOCUMENT_ENGINES] {
        let srv = TestServer::start().await;
        seed(&srv, inner, tail).await;
        for filter in ["WHERE i.id <> o.k", "WHERE i.k = o.k ORDER BY i.v LIMIT 5"] {
            a_star_lists_the_inner_select_list(
                &srv,
                &format!("LATERAL (SELECT i.v AS w, i.v + 1 AS y FROM {inner} i {filter}) l"),
            )
            .await;
        }
    }
}

/// Swapped inner names each show their own source value. Reading the source
/// key twice answers `S0` under both names.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn swapped_inner_names_keep_their_values() {
    let srv = TestServer::start().await;
    let (inner, tail) = EQUALITY_ENGINES[0];
    seed(&srv, inner, tail).await;
    let sql = format!(
        "SELECT * FROM lso_outer o, \
         LATERAL (SELECT i.id AS secret, i.secret AS id FROM {inner} i WHERE i.id = 'r1' \
         AND i.id <> o.k) l"
    );
    let (columns, rows) = answer(&srv, &sql).await;
    assert_eq!(columns, ["id", "k", "secret", "id"]);
    assert_eq!(rows, vec![vec!["o1", "x", "r1", "S0"]]);
}

/// The other statements and routes that read the star: a later join, a WHERE
/// subquery, `DISTINCT ON`, ORDER BY, LEFT JOIN, a transaction block, the
/// extended protocol and HTTP.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_reader_of_the_star_sees_the_inner_select_list() {
    let srv = TestServer::start().await;
    let (inner, tail) = EQUALITY_ENGINES[0];
    seed(&srv, inner, tail).await;
    let lateral = format!("LATERAL (SELECT i.v FROM {inner} i WHERE i.id <> o.k) l");
    let two = vec![vec!["o1", "x", "7"]; 2];

    for sql in [
        format!("SELECT * FROM lso_outer o, {lateral}"),
        format!("SELECT * FROM lso_outer o LEFT JOIN {lateral} ON true"),
        format!("SELECT * FROM lso_outer o, {lateral} ORDER BY l.v DESC"),
        format!(
            "SELECT * FROM lso_outer o, {lateral} WHERE o.id IN (SELECT p.id FROM lso_outer p)"
        ),
    ] {
        let (columns, rows) = answer(&srv, &sql).await;
        assert_eq!(columns, ["id", "k", "v"], "{sql}");
        assert_eq!(rows, two, "{sql}");
    }

    let one = format!("SELECT DISTINCT ON (o.id) * FROM lso_outer o, {lateral}");
    let (columns, rows) = answer(&srv, &one).await;
    assert_eq!(columns, ["id", "k", "v"], "{one}");
    assert_eq!(rows, two[..1], "{one}");

    let joined =
        format!("SELECT * FROM lso_outer o JOIN {lateral} ON true JOIN lso_outer p ON p.id = o.id");
    let (columns, rows) = answer(&srv, &joined).await;
    assert_eq!(columns, ["id", "k", "v", "id", "k"], "{joined}");
    assert_eq!(rows, vec![vec!["o1", "x", "7", "o1", "x"]; 2], "{joined}");

    let star = format!("SELECT * FROM lso_outer o, {lateral}");
    run(&srv, "BEGIN").await;
    let (columns, rows) = answer(&srv, &star).await;
    run(&srv, "COMMIT").await;
    assert_eq!(columns, ["id", "k", "v"], "in a block: {star}");
    assert_eq!(rows, two, "in a block: {star}");

    let extended = srv
        .client
        .query(star.as_str(), &[])
        .await
        .unwrap_or_else(|e| panic!("{star}: {e}"));
    let shown: Vec<&str> = extended[0].columns().iter().map(|c| c.name()).collect();
    assert_eq!(extended.len(), 2, "extended: {star}");
    assert!(!shown.contains(&"secret"), "extended: {shown:?}");
    assert!(!shown.contains(&"l.secret"), "extended: {shown:?}");

    let (status, body) = srv.http_query(&star).await;
    assert_eq!(status, 200, "{body}");
    assert!(!body.contains("secret"), "{body}");
    assert!(!body.contains("S0"), "{body}");
}

/// A CTE, a derived table and `INSERT ... SELECT` read the rows by output
/// name. Rows keyed `l.v` answer NULL for the sum, for the renamed column and
/// for each stored value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reader_by_output_name_finds_each_lateral_column() {
    for (inner, tail) in &EQUALITY_ENGINES[..DOCUMENT_ENGINES] {
        let srv = TestServer::start().await;
        seed(&srv, inner, tail).await;
        for (n, filter) in [
            "WHERE i.id <> o.k",
            "WHERE i.k = o.k ORDER BY i.v LIMIT 5",
            "WHERE i.k = o.k",
        ]
        .iter()
        .enumerate()
        {
            let from = format!(
                "FROM lso_outer o, LATERAL (SELECT i.id, i.v AS w FROM {inner} i {filter}) l"
            );
            for list in ["l.*", "l.id, l.w"] {
                let body = format!("SELECT {list} {from}");
                for sql in [
                    format!("SELECT sum(d.w) FROM ({body}) d"),
                    format!("WITH d AS ({body}) SELECT sum(d.w) FROM d"),
                ] {
                    let (_, rows) = answer(&srv, &sql).await;
                    assert_eq!(rows, vec![vec!["14"]], "{sql}");
                }
            }
            let target = format!("lso_target_{n}");
            run(
                &srv,
                &format!(
                    "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, w INT) \
                     WITH (engine='document_strict')"
                ),
            )
            .await;
            run(
                &srv,
                &format!("INSERT INTO {target} (id, w) SELECT l.id, l.w {from}"),
            )
            .await;
            let (_, rows) = answer(&srv, &format!("SELECT id, w FROM {target} ORDER BY id")).await;
            assert_eq!(rows, vec![vec!["r1", "7"], vec!["r2", "7"]], "{target}");
        }
    }
}

/// `INSERT INTO t SELECT l.*` copies the exposed columns alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_insert_from_a_lateral_star_stores_no_unselected_column() {
    let srv = TestServer::start().await;
    let (inner, tail) = EQUALITY_ENGINES[0];
    seed(&srv, inner, tail).await;
    run(&srv, "CREATE COLLECTION lso_copy").await;
    run(
        &srv,
        &format!(
            "INSERT INTO lso_copy SELECT l.* FROM lso_outer o, \
             LATERAL (SELECT i.v FROM {inner} i WHERE i.id <> o.k) l"
        ),
    )
    .await;
    let (columns, rows) = answer(&srv, "SELECT * FROM lso_copy").await;
    assert_eq!(rows.len(), 2);
    assert!(
        columns.iter().all(|c| !c.contains("secret")),
        "stored columns: {columns:?}"
    );
}

/// A CTE over the star of a LATERAL join keeps each column when a join reads
/// it, once or twice.
#[tokio::test]
async fn a_join_reads_every_column_of_a_cte_over_a_lateral_star() {
    let server = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION cl_t (id INT PRIMARY KEY, g TEXT)",
        "CREATE COLLECTION cl_r (rid INT PRIMARY KEY, rg TEXT, name TEXT)",
        "INSERT INTO cl_t (id, g) VALUES (1, 'x')",
        "INSERT INTO cl_r (rid, rg, name) VALUES (10, 'x', 'Ex')",
    ] {
        server.exec(sql).await.expect(sql);
    }
    let with = "WITH q AS (SELECT * FROM cl_t t, \
                LATERAL (SELECT r.name FROM cl_r r WHERE r.rg = t.g) l)";
    for (read, expected) in [
        (
            "SELECT a.name, a.id FROM q a CROSS JOIN cl_r r",
            vec!["Ex", "1"],
        ),
        (
            "SELECT a.name, b.id FROM q a JOIN q b ON a.id = b.id",
            vec!["Ex", "1"],
        ),
        (
            "SELECT q.*, r.rid AS z FROM q CROSS JOIN cl_r r",
            vec!["1", "x", "Ex", "10"],
        ),
    ] {
        let sql = format!("{with} {read}");
        assert_eq!(
            server.query_rows(&sql).await.expect(&sql),
            vec![expected],
            "{sql}"
        );
    }
}
