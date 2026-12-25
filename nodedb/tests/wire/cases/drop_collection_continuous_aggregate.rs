// SPDX-License-Identifier: BUSL-1.1

//! A continuous aggregate or a retention policy blocks the drop of its
//! collection, so neither acts on a later collection of the same name.

use nodedb_test_support::pgwire_harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_with_a_continuous_aggregate_is_not_dropped() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION dca_m (ts TIMESTAMP TIME_KEY, cpu FLOAT) \
         WITH (engine='timeseries', partition_by='1h')",
    )
    .await
    .expect("create source");
    srv.exec("CREATE CONTINUOUS AGGREGATE dca_agg ON dca_m BUCKET '1h' AGGREGATE max(cpu) AS m")
        .await
        .expect("create aggregate");

    for sql in ["DROP COLLECTION dca_m", "DROP COLLECTION dca_m PURGE"] {
        let err = srv.exec(sql).await.expect_err(sql);
        assert!(err.contains("dca_agg"), "{sql}: {err}");
    }

    srv.exec("DROP CONTINUOUS AGGREGATE dca_agg")
        .await
        .expect("drop aggregate");
    srv.exec("DROP COLLECTION dca_m PURGE")
        .await
        .expect("the source drops once nothing reads it");
}

/// The check reads the block's own DDL: a dependent the block created blocks
/// the drop, and one the block dropped does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_check_sees_the_ddl_of_its_own_block() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION dcb_m (ts TIMESTAMP TIME_KEY, cpu FLOAT) \
         WITH (engine='timeseries', partition_by='1h')",
    )
    .await
    .expect("create source");
    let create = "CREATE CONTINUOUS AGGREGATE dcb_agg ON dcb_m BUCKET '1h' AGGREGATE max(cpu) AS m";

    srv.exec("BEGIN").await.expect("begin");
    srv.exec(create).await.expect("create in the block");
    let err = srv
        .exec("DROP COLLECTION dcb_m")
        .await
        .expect_err("the block's aggregate blocks the drop");
    assert!(err.contains("dcb_agg"), "{err}");
    srv.exec("ROLLBACK").await.expect("rollback");

    srv.exec(create).await.expect("create");
    for sql in [
        "BEGIN",
        "DROP CONTINUOUS AGGREGATE dcb_agg",
        "DROP COLLECTION dcb_m",
        "COMMIT",
    ] {
        srv.exec(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }

    // A dropped source is no source.
    let err = srv.exec(create).await.expect_err("the source is dropped");
    assert!(err.contains("42P01"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collection_with_a_retention_policy_is_not_dropped() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION drp_m (ts TIMESTAMP TIME_KEY, cpu FLOAT) \
         WITH (engine='timeseries', partition_by='1h')",
    )
    .await
    .expect("create collection");
    srv.exec("CREATE RETENTION POLICY drp_policy ON drp_m (RAW RETAIN '7d')")
        .await
        .expect("create policy");

    let err = srv
        .exec("DROP COLLECTION drp_m")
        .await
        .expect_err("the policy blocks the drop");
    assert!(err.contains("drp_policy"), "{err}");

    srv.exec("DROP RETENTION POLICY drp_policy")
        .await
        .expect("drop policy");
    srv.exec("DROP COLLECTION drp_m")
        .await
        .expect("the collection drops once no policy names it");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_alert_blocks_the_drop_and_a_dropped_collection_takes_no_new_rule() {
    let srv = TestServer::start().await;
    let create = "CREATE COLLECTION dal_m (ts TIMESTAMP TIME_KEY, cpu FLOAT) \
                  WITH (engine='timeseries', partition_by='1h')";
    let alert = "CREATE ALERT dal_alert ON dal_m CONDITION avg(cpu) > 90 WINDOW '5m'";
    srv.exec(create).await.expect("create collection");
    srv.exec(alert).await.expect("create alert");

    let err = srv
        .exec("DROP COLLECTION dal_m")
        .await
        .expect_err("the alert blocks the drop");
    assert!(err.contains("dal_alert"), "{err}");

    srv.exec("DROP ALERT dal_alert").await.expect("drop alert");
    srv.exec("DROP COLLECTION dal_m").await.expect("drop");
    for sql in [
        alert,
        "CREATE RETENTION POLICY dal_policy ON dal_m (RAW RETAIN '7d')",
        "CREATE MATERIALIZED VIEW dal_view ON dal_m AS SELECT cpu FROM dal_m",
    ] {
        let err = srv.exec(sql).await.expect_err(sql);
        assert!(err.contains("42P01"), "{sql}: {err}");
    }
    srv.exec(create)
        .await
        .expect("a dropped name with no dependent is created again");
}
