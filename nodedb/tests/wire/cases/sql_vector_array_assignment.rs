// SPDX-License-Identifier: BUSL-1.1

//! `ARRAY[...]` assigned to a declared `VECTOR(dim)` column outside `VALUES`.
//!
//! `UPDATE ... SET`, `ON CONFLICT DO UPDATE SET`, and `UPDATE ... FROM` fold
//! a constant array and coerce it the way an `INSERT` row is coerced. A
//! fractional element reaches the strict encoder as a float, and a refused
//! array fails with the same error the `INSERT` gives.

use crate::harness::TestServer;

/// The numbers of a rendered vector cell: `{0.1,0.2}` or `[0.1,0.2]`.
fn vector_numbers(cell: &str) -> Vec<f64> {
    cell.trim_matches(|c| matches!(c, '[' | ']' | '{' | '}'))
        .split(',')
        .map(|n| {
            n.trim()
                .parse::<f64>()
                .unwrap_or_else(|e| panic!("vector element {n:?} of {cell:?}: {e}"))
        })
        .collect()
}

/// Read the `emb` of row `id` and compare it to `expected` within `f32`
/// precision.
async fn assert_emb(server: &TestServer, collection: &str, id: i64, expected: &[f64]) {
    let rows = server
        .query_text(&format!("SELECT emb FROM {collection} WHERE id = {id}"))
        .await
        .unwrap_or_else(|e| panic!("SELECT {collection} {id}: {e}"));
    assert_eq!(
        rows.len(),
        1,
        "{collection} {id}: expected one row, got {rows:?}"
    );
    let got = vector_numbers(&rows[0]);
    assert_eq!(
        got.len(),
        expected.len(),
        "{collection} {id}: element count of {:?}",
        rows[0]
    );
    for (g, e) in got.iter().zip(expected) {
        assert!(
            (g - e).abs() < 1e-6,
            "{collection} {id}: stored {:?}, expected {expected:?}",
            rows[0]
        );
    }
}

/// A strict collection with a `VECTOR(2)` column, seeded with row 1.
async fn create_seeded(server: &TestServer, name: &str) {
    server
        .exec(&format!(
            "CREATE COLLECTION {name} (id INT PRIMARY KEY, emb VECTOR(2)) \
             WITH (engine = 'document_strict')"
        ))
        .await
        .unwrap_or_else(|e| panic!("CREATE {name}: {e}"));
    server
        .exec(&format!(
            "INSERT INTO {name} (id, emb) VALUES (1, ARRAY[1.0, 0.0])"
        ))
        .await
        .unwrap_or_else(|e| panic!("seed {name}: {e}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_set_of_a_fractional_array_stores_the_vector() {
    let server = TestServer::start().await;
    create_seeded(&server, "vec_asg_upd").await;

    server
        .exec("UPDATE vec_asg_upd SET emb = ARRAY[0.0, 1.0] WHERE id = 1")
        .await
        .expect("SET ARRAY[0.0, 1.0] on VECTOR(2)");
    assert_emb(&server, "vec_asg_upd", 1, &[0.0, 1.0]).await;

    server
        .exec("UPDATE vec_asg_upd SET emb = ARRAY[-0.5, 0.25] WHERE id = 1")
        .await
        .expect("SET an ARRAY with a negated element on VECTOR(2)");
    assert_emb(&server, "vec_asg_upd", 1, &[-0.5, 0.25]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn on_conflict_do_update_of_a_fractional_array_stores_the_vector() {
    let server = TestServer::start().await;
    create_seeded(&server, "vec_asg_conflict").await;

    server
        .exec(
            "INSERT INTO vec_asg_conflict (id, emb) VALUES (1, ARRAY[0.5, 0.5]) \
             ON CONFLICT (id) DO UPDATE SET emb = ARRAY[0.0, 1.0]",
        )
        .await
        .expect("DO UPDATE SET ARRAY[0.0, 1.0] on VECTOR(2)");
    assert_emb(&server, "vec_asg_conflict", 1, &[0.0, 1.0]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_from_of_a_fractional_array_stores_the_vector() {
    let server = TestServer::start().await;
    create_seeded(&server, "vec_asg_from").await;
    server
        .exec("CREATE COLLECTION vec_asg_src (id INT PRIMARY KEY, label TEXT)")
        .await
        .expect("create source");
    server
        .exec("INSERT INTO vec_asg_src (id, label) VALUES (1, 'a')")
        .await
        .expect("seed source");

    server
        .exec(
            "UPDATE vec_asg_from SET emb = ARRAY[0.0, 1.0] FROM vec_asg_src \
             WHERE vec_asg_from.id = vec_asg_src.id",
        )
        .await
        .expect("UPDATE ... FROM SET ARRAY[0.0, 1.0] on VECTOR(2)");
    assert_emb(&server, "vec_asg_from", 1, &[0.0, 1.0]).await;
}

/// A wrong element count and a text element fail on `SET` with the error the
/// `INSERT` gives, and the stored vector is unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_set_refuses_an_array_as_insert_does() {
    let server = TestServer::start().await;
    create_seeded(&server, "vec_asg_bad").await;

    for (array, sqlstate, detail) in [
        ("ARRAY[0.1, 0.2, 0.3]", "22000", "got 3 elements"),
        ("ARRAY[0.1, 'abc']", "42804", "emb"),
    ] {
        let insert_err = server
            .exec(&format!(
                "INSERT INTO vec_asg_bad (id, emb) VALUES (2, {array})"
            ))
            .await
            .expect_err("INSERT refuses");
        let update_err = server
            .exec(&format!(
                "UPDATE vec_asg_bad SET emb = {array} WHERE id = 1"
            ))
            .await
            .expect_err("UPDATE refuses");
        for (verb, err) in [("INSERT", &insert_err), ("UPDATE", &update_err)] {
            assert!(
                err.contains(sqlstate) && err.contains(detail),
                "{verb} {array}: expected SQLSTATE {sqlstate} and {detail:?}: {err}"
            );
        }
    }
    assert_emb(&server, "vec_asg_bad", 1, &[1.0, 0.0]).await;
}
