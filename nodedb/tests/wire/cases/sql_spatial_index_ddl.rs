// SPDX-License-Identifier: BUSL-1.1

//! `CREATE SPATIAL INDEX` DDL acceptance and option validation: every
//! documented statement form is accepted, and every unsupported `USING` /
//! `PRECISION` / trailing-token shape is a rejection, not a silent fallback.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_accepts_documented_fields_form() {
    // `CREATE SPATIAL INDEX ON <collection> FIELDS <field>` is the form shown
    // in `docs/spatial.md` and `docs/bitemporal.md`.
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_fields \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SPATIAL INDEX ON si_fields FIELDS location")
        .await
        .expect("documented FIELDS form must be accepted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_accepts_documented_unnamed_paren_form() {
    // `CREATE SPATIAL INDEX ON <collection>(<field>) USING RTREE` is the form
    // shown in `docs/query-language.md` — no index name before `ON`.
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_paren \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();
    server
        .exec("CREATE SPATIAL INDEX ON si_paren(location) USING RTREE")
        .await
        .expect("documented unnamed collection(field) form must be accepted");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_rejects_unknown_using_type() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_using \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();

    // Anything that is not RTREE or GEOHASH currently falls through to RTREE,
    // so a user asking for an index type that does not exist gets a different
    // one and is never told.
    server
        .expect_error(
            "CREATE SPATIAL INDEX idx_si_using ON si_using(location) USING QUADTREE",
            "quadtree",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_rejects_out_of_range_precision() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_prec \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();

    // Geohash precision tops out at 12. A larger value is silently clamped,
    // so the index is built at a resolution the statement did not request.
    server
        .expect_error(
            "CREATE SPATIAL INDEX idx_si_prec ON si_prec(location) USING GEOHASH PRECISION 99",
            "precision",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_rejects_non_numeric_precision() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_prectext \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();

    // A value that does not parse must be an error, not a silent fall back to
    // the zero default.
    server
        .expect_error(
            "CREATE SPATIAL INDEX idx_si_prectext ON si_prectext(location) \
             USING GEOHASH PRECISION high",
            "precision",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_index_rejects_unrecognized_trailing_tokens() {
    let server = TestServer::start().await;
    server
        .exec(
            "CREATE COLLECTION si_tail \
             COLUMNS (id TEXT, location GEOMETRY, name TEXT) \
             WITH (engine='spatial')",
        )
        .await
        .unwrap();

    // Tokens past the recognized option keywords are dropped on the floor, so
    // a mistyped or unsupported clause reads as a successful CREATE.
    server
        .expect_error(
            "CREATE SPATIAL INDEX idx_si_tail ON si_tail(location) WITH (index = 'rtree')",
            "unrecognized option 'WITH'",
        )
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_spatial_and_sparse_index_require_active_collection() {
    let server = TestServer::start().await;
    server.exec("CREATE COLLECTION si_dropped").await.unwrap();
    server.exec("DROP COLLECTION si_dropped").await.unwrap();

    for sql in [
        "CREATE SPATIAL INDEX idx_sp_miss ON no_such_si_coll(location) USING RTREE",
        "CREATE SPATIAL INDEX IF NOT EXISTS idx_sp_miss_ine ON no_such_si_coll(location) USING RTREE",
        "CREATE SPATIAL INDEX idx_sp_drop ON si_dropped(location) USING RTREE",
        "CREATE SPATIAL INDEX IF NOT EXISTS idx_sp_drop_ine ON si_dropped(location) USING RTREE",
        "CREATE SPARSE INDEX idx_sr_miss ON no_such_si_coll(terms)",
        "CREATE SPARSE INDEX IF NOT EXISTS idx_sr_miss_ine ON no_such_si_coll(terms)",
        "CREATE SPARSE INDEX idx_sr_drop ON si_dropped(terms)",
        "CREATE SPARSE INDEX IF NOT EXISTS idx_sr_drop_ine ON si_dropped(terms)",
    ] {
        let err = server
            .exec(sql)
            .await
            .expect_err("missing or inactive collection must be rejected");
        assert!(err.contains("42P01"), "{sql}: got {err}");
    }

    let indexes = server.query_rows("SHOW INDEXES").await.unwrap();
    assert!(
        indexes.is_empty(),
        "rejected spatial/sparse index creates must leave SHOW INDEXES clean: {indexes:?}"
    );
}
