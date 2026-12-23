// SPDX-License-Identifier: BUSL-1.1

//! A `CHECK` with a subquery judges the row a write stores, on every write
//! shape and every engine with SQL rows.
//!
//! The Control Plane reads the subquery's values and the Data Plane compares
//! the stored field with them. A violation answers `23514` and changes no row.

use crate::harness::TestServer;

/// One collection shape per engine: a key `id` and two integers.
const ENGINES: &[(&str, &str)] = &[
    (
        "strict",
        "(id TEXT PRIMARY KEY, qty INT, n INT) WITH (engine='document_strict')",
    ),
    ("schemaless", ""),
    (
        "columnar",
        "(id TEXT PRIMARY KEY, qty INT, n INT) WITH (engine='columnar')",
    ),
    (
        "kv",
        "(id TEXT PRIMARY KEY, qty INT, n INT) WITH (engine='kv')",
    ),
    (
        "spatial",
        "(id TEXT PRIMARY KEY, qty INT, n INT, g GEOMETRY SPATIAL_INDEX) WITH (engine='spatial')",
    ),
];

const PASSWORD: &str = "check-subquery-7";

async fn exec(server: &TestServer, sql: &str) {
    server
        .exec(sql)
        .await
        .unwrap_or_else(|e| panic!("run {sql}: {e}"));
}

/// A server with `allowed`, whose `q` holds 1, 5 and 10.
async fn fixture() -> TestServer {
    let server = TestServer::start().await;
    exec(
        &server,
        "CREATE COLLECTION allowed (id TEXT PRIMARY KEY, q INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "INSERT INTO allowed (id, q) VALUES ('1', 1), ('2', 5), ('3', 10)",
    )
    .await;
    server
}

/// Create `name` with `CHECK (NEW.qty IN (SELECT q FROM allowed))` and the
/// stored row `('s', 5, -9)`.
async fn checked(server: &TestServer, name: &str, shape: &str) {
    exec(server, &format!("CREATE COLLECTION {name} {shape}")).await;
    exec(
        server,
        &format!(
            "ALTER COLLECTION {name} ADD CONSTRAINT known_qty \
             CHECK (NEW.qty IN (SELECT q FROM allowed))"
        ),
    )
    .await;
    exec(
        server,
        &format!("INSERT INTO {name} (id, qty, n) VALUES ('s', 5, -9)"),
    )
    .await;
}

/// The `id=qty` pairs of `name`, in key order.
async fn stored(server: &TestServer, name: &str) -> Vec<String> {
    let mut rows: Vec<String> = server
        .query_rows(&format!("SELECT id, qty FROM {name}"))
        .await
        .unwrap_or_else(|e| panic!("read {name}: {e}"))
        .into_iter()
        .map(|row| row.join("="))
        .collect();
    rows.sort();
    rows
}

fn code(error: &tokio_postgres::Error) -> Option<&str> {
    error.code().map(|code| code.code())
}

/// Assert `sql` answers `23514` and names the constraint.
async fn assert_violates(server: &TestServer, sql: &str) {
    let error = server
        .client
        .simple_query(sql)
        .await
        .expect_err(&format!("{sql} must violate the CHECK"));
    assert_eq!(code(&error), Some("23514"), "{sql}: {error:?}");
    assert!(
        format!("{error:?}").contains("known_qty"),
        "{sql} must name the constraint: {error:?}"
    );
}

/// Wrong value: a row with a `qty` the subquery does not return, or a changed
/// `s=5`. Mutation that turns it red: send a staged write with no facts and
/// let the Data Plane pass a `CHECK` that has none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_shape_is_judged_on_every_engine() {
    let server = fixture().await;
    for (engine, shape) in ENGINES {
        let name = format!("deny_{engine}");
        checked(&server, &name, shape).await;
        let quoted = format!("\"{name}\"");
        let mut refused = vec![
            format!("INSERT INTO {name} (id, qty) VALUES ('a', 5), ('b', -2)"),
            format!("INSERT INTO {name} {{ id: 'o', qty: -12 }}"),
            format!("/* c */ INSERT INTO {name} (id, qty) VALUES ('lc', -9)"),
            format!("INSERT  INTO {name} (id, qty) VALUES ('nl', -10)"),
            format!("INSERT INTO {quoted} (id, qty) VALUES ('qt', -11)"),
            format!(
                "INSERT INTO {name} (id, qty) VALUES ('s', 10) \
                 ON CONFLICT (id) DO UPDATE SET qty = -1"
            ),
            format!(
                "INSERT INTO {name} (id, qty, n) VALUES ('s', 10, -7) \
                 ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.n"
            ),
            format!("UPSERT INTO {name} (id, qty) VALUES ('s', -3)"),
            format!("UPDATE {name} SET qty = -4 WHERE id = 's'"),
            format!("UPDATE {name} SET qty = -5 WHERE qty > 0"),
            format!("UPDATE {name} SET qty = -6"),
        ];
        // `INSERT ... SELECT` writes document collections only.
        if matches!(*engine, "strict" | "schemaless") {
            refused.push(format!(
                "INSERT INTO {name} (id, qty) SELECT 'is', -8 FROM allowed WHERE id = '1'"
            ));
        }
        // A KV `UPDATE` assigns literals only.
        if *engine != "kv" {
            refused.push(format!("UPDATE {name} SET qty = n WHERE id = 's'"));
            refused.push(format!("UPDATE {name} SET qty = qty - 100 WHERE id = 's'"));
        }
        // A columnless `INSERT` needs declared columns, and KV refuses it.
        match *engine {
            "strict" | "columnar" => {
                refused.push(format!("INSERT INTO {name} VALUES ('c', -3, 0)"));
            }
            "spatial" => refused.push(format!(
                "INSERT INTO {name} VALUES ('c', -3, 0, ST_Point(1, 1))"
            )),
            _ => {}
        }
        for sql in refused {
            assert_violates(&server, &sql).await;
            assert_eq!(stored(&server, &name).await, ["s=5"], "after {sql}");
        }
    }
}

/// Wrong value: `42601` or `0A000`, a refusal of a write that meets the
/// `CHECK`. Mutation that turns it red: resolve the facts from the statement
/// text, which holds no value for a computed field.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_write_shape_that_meets_the_check_applies() {
    let server = fixture().await;
    for (engine, shape) in ENGINES {
        let name = format!("pass_{engine}");
        checked(&server, &name, shape).await;
        let mut expected = vec!["s=1", "u=5"];
        if matches!(*engine, "strict" | "schemaless") {
            exec(
                &server,
                &format!("INSERT INTO {name} (id, qty) SELECT 'is', q FROM allowed WHERE id = '1'"),
            )
            .await;
            expected.insert(0, "is=1");
        }
        if *engine != "kv" {
            exec(
                &server,
                &format!("UPDATE {name} SET qty = n + 19 WHERE id = 's'"),
            )
            .await;
        }
        for sql in [
            format!("UPDATE {name} SET qty = 10 WHERE id = 's'"),
            format!(
                "INSERT INTO {name} (id, qty) VALUES ('s', 1) \
                 ON CONFLICT (id) DO UPDATE SET qty = EXCLUDED.qty"
            ),
            format!("UPSERT INTO {name} (id, qty) VALUES ('u', 5)"),
        ] {
            exec(&server, &sql).await;
        }
        assert_eq!(stored(&server, &name).await, expected, "{engine}");
    }
}

/// Wrong value: rows `s.id = -11`. Mutation that turns it red: leave the
/// paged `MERGE` route on for a checked collection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn merge_is_judged_in_both_arms() {
    let server = fixture().await;
    checked(&server, "merged", ENGINES[0].1).await;
    exec(
        &server,
        "CREATE COLLECTION src (id TEXT PRIMARY KEY, v INT)",
    )
    .await;
    exec(
        &server,
        "INSERT INTO src (id, v) VALUES ('s', -4), ('x', 10)",
    )
    .await;
    assert_violates(
        &server,
        "MERGE INTO merged t USING src s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET qty = s.v \
         WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.v)",
    )
    .await;
    assert_violates(
        &server,
        "MERGE INTO merged t USING src s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, -11)",
    )
    .await;
    assert_eq!(stored(&server, "merged").await, ["s=5"]);
    exec(
        &server,
        "MERGE INTO merged t USING src s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, qty) VALUES (s.id, s.v)",
    )
    .await;
    assert_eq!(stored(&server, "merged").await, ["s=5", "x=10"]);
}

/// Wrong value: `42601` for the bound `5`, and a stored `-2`. Mutation that
/// turns it red: judge the text, where `$2` is no value.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bound_parameters_are_judged() {
    let server = fixture().await;
    checked(&server, "bound", ENGINES[0].1).await;
    let insert = "INSERT INTO bound (id, qty) VALUES ($1, $2)";
    server
        .client
        .execute(insert, &[&"ok", &5_i32])
        .await
        .expect("5 is a known quantity");
    let error = server
        .client
        .execute(insert, &[&"no", &-2_i32])
        .await
        .expect_err("-2 is not a known quantity");
    assert_eq!(code(&error), Some("23514"), "{error:?}");
    assert_eq!(stored(&server, "bound").await, ["ok=5", "s=5"]);
}

/// Wrong value: `p=-6` or `tg=-7`, a row a body wrote. Mutation that turns it
/// red: stage a system transaction's write with no facts and no refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn procedure_and_trigger_bodies_are_judged() {
    let server = fixture().await;
    checked(&server, "bodies", ENGINES[0].1).await;
    exec(
        &server,
        "CREATE PROCEDURE add_bad() BEGIN INSERT INTO bodies (id, qty) VALUES ('p', -6); END",
    )
    .await;
    assert_violates(&server, "CALL add_bad()").await;
    exec(
        &server,
        "CREATE COLLECTION src (id TEXT PRIMARY KEY, v INT)",
    )
    .await;
    exec(
        &server,
        "CREATE SYNC TRIGGER copy_row AFTER INSERT ON src FOR EACH ROW \
         BEGIN INSERT INTO bodies (id, qty) VALUES (NEW.id, NEW.v); END",
    )
    .await;
    assert_violates(&server, "INSERT INTO src (id, v) VALUES ('tg', -7)").await;
    exec(&server, "INSERT INTO src (id, v) VALUES ('good', 10)").await;
    assert_eq!(stored(&server, "bodies").await, ["good=10", "s=5"]);
}

/// Three values. Wrong value: a refused `NULL`, or a refused `7` under
/// `NOT IN` over a set with a `NULL`. Mutation that turns it red: drop `NULL`
/// from the values the write carries, or treat an unknown result as false.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn null_is_unknown_and_unknown_passes() {
    let server = fixture().await;
    for (engine, shape) in ENGINES {
        let name = format!("nulls_{engine}");
        checked(&server, &name, shape).await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('nul', NULL)"),
        )
        .await;
        exec(&server, &format!("INSERT INTO {name} (id) VALUES ('abs')")).await;
    }

    exec(
        &server,
        "CREATE COLLECTION banned (id TEXT PRIMARY KEY, q INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "CREATE COLLECTION unbanned (id TEXT PRIMARY KEY, qty INT) WITH (engine='document_strict')",
    )
    .await;
    exec(
        &server,
        "ALTER COLLECTION unbanned ADD CONSTRAINT known_qty \
         CHECK (NEW.qty NOT IN (SELECT q FROM banned))",
    )
    .await;
    // An empty set bans nothing.
    exec(&server, "INSERT INTO unbanned (id, qty) VALUES ('a', 3)").await;
    exec(
        &server,
        "INSERT INTO banned (id, q) VALUES ('1', 3), ('2', NULL)",
    )
    .await;
    assert_violates(&server, "INSERT INTO unbanned (id, qty) VALUES ('b', 3)").await;
    exec(&server, "INSERT INTO unbanned (id, qty) VALUES ('c', 7)").await;
    assert_eq!(stored(&server, "unbanned").await, ["a=3", "c=7"]);
}

/// An empty set holds no value, so `IN` is false and refuses.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_empty_set_refuses_in() {
    let server = fixture().await;
    checked(&server, "no_values", ENGINES[0].1).await;
    exec(&server, "DELETE FROM allowed").await;
    assert_violates(&server, "INSERT INTO no_values (id, qty) VALUES ('a', 5)").await;
}

/// Wrong value: a refused `42`, whose row the block staged, or a kept `42`
/// after ROLLBACK. Mutation that turns it red: read the subquery without the
/// block's transaction id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_reads_its_own_staged_rows() {
    let server = fixture().await;
    for (engine, shape) in ENGINES {
        let name = format!("block_{engine}");
        checked(&server, &name, shape).await;
        exec(&server, "BEGIN").await;
        exec(&server, "INSERT INTO allowed (id, q) VALUES ('new', 42)").await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('b', 42)"),
        )
        .await;
        exec(&server, "ROLLBACK").await;
        assert_violates(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('b', 42)"),
        )
        .await;

        exec(&server, "BEGIN").await;
        exec(&server, "DELETE FROM allowed WHERE id = '3'").await;
        assert_violates(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('b', 10)"),
        )
        .await;
        exec(&server, "ROLLBACK").await;
        assert_eq!(stored(&server, &name).await, ["s=5"], "{engine}");
    }
}

/// Wrong value: a COMMIT that stores `b=10` after `10` left `allowed`.
/// Mutation that turns it red: read the subquery outside the read set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_concurrent_change_of_the_read_rows_fails_commit() {
    let server = fixture().await;
    checked(&server, "raced", ENGINES[0].1).await;
    exec(
        &server,
        &format!("CREATE USER check_racer PASSWORD '{PASSWORD}'"),
    )
    .await;
    exec(&server, "GRANT ROLE readwrite TO check_racer").await;
    let (other, handle) = server
        .connect_as("check_racer", PASSWORD)
        .await
        .expect("second connection");

    exec(&server, "BEGIN").await;
    exec(&server, "INSERT INTO raced (id, qty) VALUES ('b', 10)").await;
    other
        .simple_query("DELETE FROM allowed WHERE id = '3'")
        .await
        .expect("delete the row the block read");
    let error = server
        .client
        .simple_query("COMMIT")
        .await
        .expect_err("the read rows changed");
    assert_eq!(code(&error), Some("40001"), "{error:?}");
    assert_eq!(stored(&server, "raced").await, ["s=5"]);
    drop(other);
    handle.abort();
}

/// A later change of the referenced collection leaves stored rows. A restart
/// replays them without a second judgment, and the `CHECK` still binds.
///
/// Wrong value: an empty collection after the restart, or a stored `10`.
/// Mutation that turns it red: judge a replayed row against an empty set.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_keeps_the_rows_and_the_check() {
    let server = fixture().await;
    for (engine, shape) in ENGINES {
        let name = format!("again_{engine}");
        checked(&server, &name, shape).await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('t', 10)"),
        )
        .await;
    }
    exec(&server, "DELETE FROM allowed WHERE id = '3'").await;

    let (server, dir) = server.take_dir();
    server.graceful_shutdown().await;
    let (server, _dir) = TestServer::open_on_path(dir).await;

    for (engine, _) in ENGINES {
        let name = format!("again_{engine}");
        assert_eq!(stored(&server, &name).await, ["s=5", "t=10"], "{engine}");
        assert_violates(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('u', 10)"),
        )
        .await;
        exec(
            &server,
            &format!("INSERT INTO {name} (id, qty) VALUES ('u', 1)"),
        )
        .await;
    }
}

/// Wrong value: `200` for `-2`, and a stored row. Mutation that turns it red:
/// run an HTTP statement of a checked collection outside a transaction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_writes_are_judged() {
    let server = fixture().await;
    checked(&server, "web", ENGINES[0].1).await;
    for sql in [
        "INSERT INTO web (id, qty) VALUES ('h', -2)",
        "INSERT INTO web (id, qty) VALUES ('s', 5) ON CONFLICT (id) DO UPDATE SET qty = -4",
    ] {
        let (status, body) = server.http_query(sql).await;
        assert_eq!(status, 409, "{sql}: {body}");
        assert!(body.contains("known_qty"), "{sql}: {body}");
    }
    server
        .http_exec("INSERT INTO web (id, qty) VALUES ('h', 10)")
        .await;
    assert_eq!(stored(&server, "web").await, ["h=10", "s=5"]);
}

/// Wrong value: a stored `bad=-2`, or a refused file whose rows are all
/// known. Mutation that turns it red: import rows as writes with no facts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copy_from_a_file_is_judged() {
    let server = fixture().await;
    checked(&server, "copied", ENGINES[0].1).await;
    let load = |rows: &str| {
        let mut file = tempfile::Builder::new()
            .suffix(".ndjson")
            .tempfile()
            .expect("create the file");
        std::io::Write::write_all(&mut file, rows.as_bytes()).expect("write the file");
        file
    };
    let bad = load("{\"id\": \"bad\", \"qty\": -2}\n");
    assert_violates(
        &server,
        &format!("COPY copied FROM '{}'", bad.path().display()),
    )
    .await;
    assert_eq!(stored(&server, "copied").await, ["s=5"]);
    let good = load("{\"id\": \"c1\", \"qty\": 1}\n{\"id\": \"c2\", \"qty\": 10}\n");
    exec(
        &server,
        &format!("COPY copied FROM '{}'", good.path().display()),
    )
    .await;
    assert_eq!(stored(&server, "copied").await, ["c1=1", "c2=10", "s=5"]);
}

/// Wrong value: an accepted constraint whose writes then all fail. Mutation
/// that turns it red: store the constraint without lowering it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_form_no_write_can_judge_is_refused_by_ddl() {
    let server = fixture().await;
    exec(&server, "CREATE COLLECTION forms").await;
    for check in [
        "EXISTS (SELECT 1 FROM allowed)",
        "NEW.qty < (SELECT max(q) FROM allowed)",
        "NEW.qty IN (SELECT q FROM allowed WHERE id = NEW.id)",
        "NEW.qty IN (SELECT q FROM allowed) OR NEW.qty = 0",
        "NEW.qty IN (SELECT q FROM allowed) AND NEW.n IN (SELECT q FROM allowed)",
    ] {
        let sql = format!("ALTER COLLECTION forms ADD CONSTRAINT known_qty CHECK ({check})");
        let error = server
            .client
            .simple_query(&sql)
            .await
            .expect_err(&format!("{sql} must be refused"));
        assert_eq!(code(&error), Some("0A000"), "{sql}: {error:?}");
    }
    exec(&server, "INSERT INTO forms (id, qty) VALUES ('a', -1)").await;
}
