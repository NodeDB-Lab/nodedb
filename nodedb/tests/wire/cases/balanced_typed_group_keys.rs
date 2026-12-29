// SPDX-License-Identifier: BUSL-1.1

//! `BALANCED` enforcement derives its group key via `index_value_text` on typed
//! row values so `INT`, `DECIMAL`, `TIMESTAMP`, `TIMESTAMPTZ`, `DURATION`, and
//! `UUID` group keys never fail open on an unbalanced write.

use crate::harness::TestServer;

const U_GROUP: &str = "11111111-1111-4111-8111-111111111111";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn balanced_enforces_decimal_timestamp_duration_uuid_and_integer_group_keys() {
    let srv = TestServer::start().await;
    srv.exec(
        "CREATE COLLECTION bal_typed WITH BALANCED ON \
         (group_key = journal_id, debit = 'DEBIT', credit = 'CREDIT', amount = amount)",
    )
    .await
    .expect("create balanced collection");

    let u_lit = format!("UUID '{U_GROUP}'");

    // Unbalanced single-leg writes MUST be refused (23602) for every typed key kind.
    for (id, key_sql) in [
        ("u_int", "101"),
        ("u_dec", "12.50"),
        ("u_ts", "TIMESTAMP '2024-01-01 02:00:00'"),
        ("u_tstz", "TIMESTAMPTZ '2024-01-01 02:00:00+00'"),
        ("u_dur", "INTERVAL '1 hour'"),
        ("u_uuid", u_lit.as_str()),
    ] {
        srv.expect_error(
            &format!(
                "INSERT INTO bal_typed (id, journal_id, entry_type, amount) \
                 VALUES ('{id}', {key_sql}, 'DEBIT', 50.00)"
            ),
            "23602",
        )
        .await;
    }

    // Balanced two-leg inserts succeed for DECIMAL (12.50 and 12.5 normalize to one key),
    // TIMESTAMP, UUID, and INT with 28-digit DECIMAL amounts.
    for (d_id, c_id, d_key, c_key) in [
        ("d_int", "c_int", "101", "101"),
        ("d_dec", "c_dec", "12.50", "12.5"),
        (
            "d_ts",
            "c_ts",
            "TIMESTAMP '2024-01-01 02:00:00'",
            "TIMESTAMP '2024-01-01 02:00:00'",
        ),
        ("d_uuid", "c_uuid", u_lit.as_str(), u_lit.as_str()),
    ] {
        srv.exec(&format!(
            "INSERT INTO bal_typed (id, journal_id, entry_type, amount) VALUES \
             ('{d_id}', {d_key}, 'DEBIT', 123456789012345678.95), \
             ('{c_id}', {c_key}, 'CREDIT', 123456789012345678.95)"
        ))
        .await
        .unwrap_or_else(|e| panic!("balanced insert for {d_id}/{c_id}: {e}"));
    }

    // Updating or deleting one leg of a DECIMAL/TIMESTAMP/UUID/INT group unbalances it (23602).
    for id in ["d_int", "d_dec", "d_ts", "d_uuid"] {
        srv.expect_error(
            &format!("UPDATE bal_typed SET amount = 123456789012345679.00 WHERE id = '{id}'"),
            "23602",
        )
        .await;
        srv.expect_error(&format!("DELETE FROM bal_typed WHERE id = '{id}'"), "23602")
            .await;
    }

    // Deleting both legs in one transaction nets to zero and succeeds.
    srv.exec("BEGIN").await.expect("begin");
    srv.exec("DELETE FROM bal_typed WHERE id = 'd_dec'")
        .await
        .expect("delete decimal debit");
    srv.exec("DELETE FROM bal_typed WHERE id = 'c_dec'")
        .await
        .expect("delete decimal credit");
    srv.exec("COMMIT").await.expect("commit balanced delete");
}
