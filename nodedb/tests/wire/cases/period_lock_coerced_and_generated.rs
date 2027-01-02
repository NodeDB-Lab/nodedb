// SPDX-License-Identifier: BUSL-1.1

//! Period lock resolution evaluates generated period columns and coerces
//! declared column types (`INT`, `UUID`) on the Control Plane so point
//! inserts, point updates, and bulk updates match the Data-Plane check.

use crate::harness::TestServer;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn period_lock_accepts_coerced_int_and_uuid_computed_updates() {
    let srv = TestServer::start().await;

    // INT period with fractional-zero computed assignment (`fp + 1.0`).
    for sql in [
        "CREATE COLLECTION pl_i_ref (pk INT PRIMARY KEY, status TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION pl_i_ent (id INT PRIMARY KEY, fp INT, amt INT) \
         WITH (engine='document_strict')",
        "ALTER COLLECTION pl_i_ent ADD PERIOD LOCK ON fp \
         REFERENCES pl_i_ref(pk) STATUS status ALLOW WRITE WHEN status IN ('OPEN')",
        "INSERT INTO pl_i_ref (pk, status) VALUES (1, 'OPEN'), (2, 'OPEN'), (3, 'CLOSED')",
        "INSERT INTO pl_i_ent (id, fp, amt) VALUES (1, 1, 10)",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    srv.exec("UPDATE pl_i_ent SET fp = fp + 1.0 WHERE id = 1")
        .await
        .expect("point update into open int period 2");
    srv.exec("UPDATE pl_i_ent SET fp = 1 WHERE id = 1")
        .await
        .expect("reset int period to 1");
    srv.exec("UPDATE pl_i_ent SET fp = fp + 1.0 WHERE amt > 0")
        .await
        .expect("bulk update into open int period 2");
    srv.expect_error("UPDATE pl_i_ent SET fp = fp + 1.0 WHERE id = 1", "23603")
        .await;

    // UUID period with uppercase literal and computed `upper(...)` move.
    let u1 = "550e8400-e29b-41d4-a716-446655440000";
    let u2 = "660e8400-e29b-41d4-a716-446655440000";
    let u2_upper = "660E8400-E29B-41D4-A716-446655440000";
    for sql in [
        "CREATE COLLECTION pl_u_ref (pk UUID PRIMARY KEY, status TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION pl_u_ent (id INT PRIMARY KEY, fp UUID, amt INT) \
         WITH (engine='document_strict')",
        "ALTER COLLECTION pl_u_ent ADD PERIOD LOCK ON fp \
         REFERENCES pl_u_ref(pk) STATUS status ALLOW WRITE WHEN status IN ('OPEN')",
        &format!(
            "INSERT INTO pl_u_ref (pk, status) VALUES (UUID '{u1}', 'OPEN'), (UUID '{u2}', 'OPEN')"
        ),
        &format!(
            "INSERT INTO pl_u_ent (id, fp, amt) VALUES (1, '{}', 10)",
            u1.to_uppercase()
        ),
    ] {
        srv.exec(sql).await.expect(sql);
    }
    srv.exec(&format!(
        "UPDATE pl_u_ent SET fp = upper('{u2}') WHERE id = 1"
    ))
    .await
    .expect("point update into open uuid period via upper()");
    assert_eq!(
        srv.query_rows("SELECT fp FROM pl_u_ent WHERE id = 1")
            .await
            .expect("read uuid period"),
        vec![vec![u2]]
    );
    srv.exec(&format!(
        "UPDATE pl_u_ent SET fp = UUID '{u1}' WHERE id = 1"
    ))
    .await
    .expect("reset uuid period");
    srv.exec(&format!(
        "UPDATE pl_u_ent SET fp = '{u2_upper}' || '' WHERE amt > 0"
    ))
    .await
    .expect("bulk update into open uuid period via computed uppercase text");
    assert_eq!(
        srv.query_rows("SELECT fp FROM pl_u_ent WHERE id = 1")
            .await
            .expect("read uuid period after bulk"),
        vec![vec![u2]]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn period_lock_evaluates_generated_period_column() {
    let srv = TestServer::start().await;
    for sql in [
        "CREATE COLLECTION pl_g_ref (pk TEXT PRIMARY KEY, status TEXT) \
         WITH (engine='document_strict')",
        "CREATE COLLECTION pl_g_ent (\
            id INT PRIMARY KEY, \
            raw_fp TEXT, \
            fp TEXT GENERATED ALWAYS AS (lower(raw_fp)) STORED, \
            amt INT\
        ) WITH (engine='document_strict')",
        "ALTER COLLECTION pl_g_ent ADD PERIOD LOCK ON fp \
         REFERENCES pl_g_ref(pk) STATUS status ALLOW WRITE WHEN status IN ('OPEN')",
        "INSERT INTO pl_g_ref (pk, status) VALUES \
         ('2026-01', 'OPEN'), ('2026-02', 'OPEN'), ('2026-03', 'CLOSED')",
        "INSERT INTO pl_g_ent (id, raw_fp, amt) VALUES (1, '2026-01', 10)",
    ] {
        srv.exec(sql).await.expect(sql);
    }
    srv.exec("UPDATE pl_g_ent SET raw_fp = '2026-02' WHERE id = 1")
        .await
        .expect("point update moving generated period to open 2026-02");
    srv.exec("UPDATE pl_g_ent SET raw_fp = '2026-01' WHERE amt > 0")
        .await
        .expect("bulk update moving generated period to open 2026-01");
    srv.expect_error(
        "UPDATE pl_g_ent SET raw_fp = '2026-03' WHERE id = 1",
        "23603",
    )
    .await;
    srv.expect_error(
        "INSERT INTO pl_g_ent (id, raw_fp, amt) VALUES (2, '2026-03', 10)",
        "23603",
    )
    .await;
}
