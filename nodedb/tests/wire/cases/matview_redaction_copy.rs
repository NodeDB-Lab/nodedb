// SPDX-License-Identifier: BUSL-1.1

//! Wire-level regression tests preventing cleartext copy or disclosure via
//! column redaction bypasses across periodic materialized views, continuous
//! aggregates, and `VALIDATE TYPEGUARD`.
//!
//! Covers both the default database and a non-default database.

use crate::harness::TestServer;

async fn setup_redacted_collections(server: &TestServer) {
    server
        .exec(
            "CREATE COLLECTION mv_red_users (id TEXT PRIMARY KEY, name TEXT, ssn TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create mv_red_users");
    server
        .exec("INSERT INTO mv_red_users (id, name, ssn) VALUES ('u1', 'alice', '123-45-6789')")
        .await
        .expect("seed mv_red_users");
    server
        .exec(
            "CREATE REDACTION POLICY mv_red_users_ssn ON mv_red_users FOR ROLE support \
             (ssn MASK '***')",
        )
        .await
        .expect("create redaction policy");

    server
        .exec(
            "CREATE COLLECTION mv_pub_orders (id TEXT PRIMARY KEY, uid TEXT, total INT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create mv_pub_orders");
    server
        .exec("INSERT INTO mv_pub_orders (id, uid, total) VALUES ('o1', 'u1', 42)")
        .await
        .expect("seed mv_pub_orders");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn periodic_matview_cagg_and_validate_typeguard_refuse_redacted_sources_across_databases() {
    let server = TestServer::start().await;
    exercise_all_checks(&server, "default").await;

    let (scoped, db_name) = TestServer::with_database("mv_redaction_db").await;
    exercise_all_checks(&scoped, &db_name).await;
}

async fn exercise_all_checks(server: &TestServer, _db_label: &str) {
    setup_redacted_collections(server).await;

    // 1. Periodic MV: direct ON source and indirect JOIN / subquery / CTE / UNION / shadow CTE.
    for (name, on_src, query) in [
        (
            "mv_direct",
            "mv_red_users",
            "SELECT id, ssn FROM mv_red_users",
        ),
        (
            "mv_join",
            "mv_pub_orders",
            "SELECT o.id AS id, u.ssn AS ssn FROM mv_pub_orders o JOIN mv_red_users u ON o.uid = u.id",
        ),
        (
            "mv_subq",
            "mv_pub_orders",
            "SELECT id FROM mv_pub_orders WHERE EXISTS (SELECT 1 FROM mv_red_users)",
        ),
        (
            "mv_cte",
            "mv_pub_orders",
            "WITH hidden AS (SELECT id, ssn FROM mv_red_users) SELECT id FROM hidden",
        ),
        (
            "mv_union",
            "mv_pub_orders",
            "SELECT id FROM mv_pub_orders UNION SELECT id FROM mv_red_users",
        ),
        (
            "mv_shadow_cte",
            "mv_pub_orders",
            "WITH mv_red_users AS (SELECT id FROM mv_red_users) SELECT id FROM mv_red_users",
        ),
    ] {
        server
            .expect_error(
                &format!("CREATE MATERIALIZED VIEW {name} ON {on_src} AS {query}"),
                "42501",
            )
            .await;
    }

    // Safe periodic MV on unredacted source (and safe non-recursive CTE shadow) succeeds.
    server
        .exec(
            "CREATE MATERIALIZED VIEW mv_safe_cte ON mv_pub_orders AS \
             WITH mv_red_users AS (SELECT id FROM mv_pub_orders) SELECT id FROM mv_red_users",
        )
        .await
        .expect("safe non-recursive CTE must succeed");
    server
        .exec("REFRESH MATERIALIZED VIEW mv_safe_cte")
        .await
        .expect("refresh of unredacted MV succeeds");

    // Late redaction policy added after MV creation refuses REFRESH rather than copying rows.
    server
        .exec(
            "CREATE COLLECTION mv_late_src (id TEXT PRIMARY KEY, secret TEXT) \
             WITH (engine='document_strict')",
        )
        .await
        .expect("create mv_late_src");
    server
        .exec("INSERT INTO mv_late_src (id, secret) VALUES ('s1', 'top-secret')")
        .await
        .expect("seed mv_late_src");
    server
        .exec(
            "CREATE MATERIALIZED VIEW mv_late ON mv_late_src AS SELECT id, secret FROM mv_late_src",
        )
        .await
        .expect("create mv before policy");
    server
        .exec("CREATE REDACTION POLICY mv_late_mask ON mv_late_src FOR ROLE analyst (secret MASK '***')")
        .await
        .expect("add redaction policy later");
    server
        .expect_error("REFRESH MATERIALIZED VIEW mv_late", "42501")
        .await;

    // 2. Continuous Aggregate: refuse redacted group_by and non-COUNT aggregates; allow COUNT(*).
    server
        .exec(
            "CREATE COLLECTION ca_red_ts \
             (ts BIGINT TIME_KEY, region TEXT, ssn TEXT, salary DOUBLE) \
             WITH (engine='timeseries')",
        )
        .await
        .expect("create timeseries collection");
    server
        .exec(
            "CREATE REDACTION POLICY ca_red_pol ON ca_red_ts FOR ROLE support \
             (ssn MASK '***', salary MASK '0')",
        )
        .await
        .expect("create cagg redaction policy");

    for bad_cagg in [
        "CREATE CONTINUOUS AGGREGATE ca_bad_grp ON ca_red_ts BUCKET '1m' \
         AGGREGATE COUNT(*) GROUP BY ssn",
        "CREATE CONTINUOUS AGGREGATE ca_bad_sum ON ca_red_ts BUCKET '1m' \
         AGGREGATE SUM(salary) GROUP BY region",
        "CREATE CONTINUOUS AGGREGATE ca_bad_avg ON ca_red_ts BUCKET '1m' \
         AGGREGATE AVG(salary) GROUP BY region",
        "CREATE CONTINUOUS AGGREGATE ca_bad_pct ON ca_red_ts BUCKET '1m' \
         AGGREGATE ts_percentile(salary, 0.95) GROUP BY region",
        "CREATE CONTINUOUS AGGREGATE ca_bad_hll ON ca_red_ts BUCKET '1m' \
         AGGREGATE approx_count_distinct(ssn) GROUP BY region",
    ] {
        server.expect_error(bad_cagg, "42501").await;
    }

    server
        .exec(
            "CREATE CONTINUOUS AGGREGATE ca_ok_cnt ON ca_red_ts BUCKET '1m' \
             AGGREGATE COUNT(*) AS n GROUP BY region",
        )
        .await
        .expect("COUNT(*) grouped by unredacted column must be allowed");

    // 3. VALIDATE TYPEGUARD refused whenever any role holds a redaction rule on target.
    server
        .exec("CREATE COLLECTION tg_red_coll")
        .await
        .expect("create tg collection");
    server
        .exec("INSERT INTO tg_red_coll { id: 't1', ssn: '999', age: 'not-int' }")
        .await
        .expect("seed tg row");
    server
        .exec("CREATE TYPEGUARD ON tg_red_coll (age INT)")
        .await
        .expect("create typeguard");
    let before = server
        .query_text("VALIDATE TYPEGUARD ON tg_red_coll")
        .await
        .expect("validate works before redaction policy");
    assert!(
        !before.is_empty(),
        "expected violation before policy, got {before:?}"
    );

    server
        .exec(
            "CREATE REDACTION POLICY tg_red_mask ON tg_red_coll FOR ROLE support (ssn MASK '***')",
        )
        .await
        .expect("add redaction policy on tg_red_coll");
    server
        .expect_error("VALIDATE TYPEGUARD ON tg_red_coll", "42501")
        .await;
}
