// SPDX-License-Identifier: BUSL-1.1

//! An inline plan answers its caller and nothing else.
//!
//! A LATERAL join runs its inner scan as an inline plan. The server streams
//! chunks of two rows here, so an inner scan of five rows spans three chunks.
//! The join must read all five, and the client receives the join's rows only:
//! the columns the statement selects, one row per joined pair.

use crate::harness::TestServer;

const CHUNK_ROWS: usize = 2;

/// The engines whose rows a LATERAL inner side scans, as `(collection, DDL
/// tail)`.
const ENGINES: [(&str, &str); 3] = [
    (
        "ipr_strict",
        "(id STRING PRIMARY KEY, grp STRING, v INT, note STRING) \
         WITH (engine='document_strict')",
    ),
    ("ipr_schemaless", "WITH (engine='document_schemaless')"),
    (
        "ipr_vector",
        "(id STRING PRIMARY KEY, vec VECTOR(3), grp STRING, v INT, note STRING) \
         WITH (engine='vector', primary='vector', vector_field='vec', dim=3)",
    ),
];

/// One outer row `o1` and five inner rows of group `o1`, `v` 1 to 5.
async fn seed(server: &TestServer, inner: &str, tail: &str) {
    for sql in [
        "CREATE COLLECTION ipr_outer (k STRING PRIMARY KEY) WITH (engine='document_strict')"
            .to_string(),
        "INSERT INTO ipr_outer (k) VALUES ('o1')".to_string(),
        format!("CREATE COLLECTION {inner} {tail}"),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for v in 1..=5 {
        let sql = if inner == "ipr_vector" {
            format!(
                "INSERT INTO {inner} (id, vec, grp, v, note) \
                 VALUES ('a{v}', ARRAY[1.0, 0.0, 0.0], 'o1', {v}, 'n{v}')"
            )
        } else {
            format!("INSERT INTO {inner} (id, grp, v, note) VALUES ('a{v}', 'o1', {v}, 'n{v}')")
        };
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn pairs(values: std::ops::RangeInclusive<i32>) -> Vec<Vec<String>> {
    values
        .map(|v| vec!["o1".to_string(), v.to_string()])
        .collect()
}

async fn sorted_rows(server: &TestServer, sql: &str) -> Vec<Vec<String>> {
    let mut rows = server
        .query_rows(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.sort();
    rows
}

/// Every LATERAL shape that runs its inner scan once per outer row, on one
/// engine.
async fn lateral_reads_every_inner_row(inner: &str, tail: &str) {
    let server = TestServer::start_with_stream_chunk_size(CHUNK_ROWS).await;
    seed(&server, inner, tail).await;

    let loop_join = format!(
        "SELECT o.k, l.v FROM ipr_outer o, \
         LATERAL (SELECT a.v FROM {inner} a WHERE a.id <> o.k) l"
    );
    assert_eq!(
        sorted_rows(&server, &loop_join).await,
        pairs(1..=5),
        "{loop_join}"
    );

    let top_k = format!(
        "SELECT o.k, l.v FROM ipr_outer o, \
         LATERAL (SELECT a.v FROM {inner} a WHERE a.grp = o.k ORDER BY a.v LIMIT 4) l"
    );
    assert_eq!(sorted_rows(&server, &top_k).await, pairs(1..=4), "{top_k}");

    // A star lists the inner SELECT list. An inner scan that answers the
    // client itself shows the unselected `note` and `grp`.
    let star = format!(
        "SELECT * FROM ipr_outer o, \
         LATERAL (SELECT a.v FROM {inner} a WHERE a.id <> o.k) l"
    );
    assert_eq!(sorted_rows(&server, &star).await, pairs(1..=5), "{star}");
    assert_eq!(
        server.query_column_names(&star).await.expect("columns"),
        ["k", "v"],
        "{star}"
    );

    let left_join = format!(
        "SELECT o.k, l.v FROM ipr_outer o \
         LEFT JOIN LATERAL (SELECT a.v FROM {inner} a WHERE a.id <> o.k) l ON true"
    );
    assert_eq!(
        sorted_rows(&server, &left_join).await,
        pairs(1..=5),
        "{left_join}"
    );

    let aggregate = format!(
        "SELECT count(*), count(l.v), sum(l.v) FROM ipr_outer o, \
         LATERAL (SELECT a.v FROM {inner} a WHERE a.id <> o.k) l"
    );
    assert_eq!(
        sorted_rows(&server, &aggregate).await,
        vec![vec!["5".to_string(), "5".to_string(), "15".to_string()]],
        "{aggregate}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lateral_over_a_strict_inner_scan_answers_the_join_rows() {
    let (inner, tail) = ENGINES[0];
    lateral_reads_every_inner_row(inner, tail).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lateral_over_a_schemaless_inner_scan_answers_the_join_rows() {
    let (inner, tail) = ENGINES[1];
    lateral_reads_every_inner_row(inner, tail).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lateral_over_a_vector_inner_scan_answers_the_join_rows() {
    let (inner, tail) = ENGINES[2];
    lateral_reads_every_inner_row(inner, tail).await;
}
