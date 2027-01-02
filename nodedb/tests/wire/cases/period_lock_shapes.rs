// SPDX-License-Identifier: BUSL-1.1

//! Period-locked writes across DML shapes and storage modes: unknown period,
//! point delete, predicate update/delete, batch insert, strict reference and
//! strict gated collections, own-transaction close before write (singular,
//! batch, point update, bulk update, bulk delete), multi-core cross-vShard,
//! and shared-lock concurrency.

use super::period_lock::{
    ORD_ANSWER_WITHIN, block, create_side, is_period_refusal, name_off, seed_period, setup,
    spawn_request, vshard,
};
use crate::harness::TestServer;

/// Run `sql` as one block on its own connection and return the answer. The
/// answer must come within the statement deadline: a halted vShard answers
/// `57014` after 30 s.
async fn answer_of(server: &TestServer, sql: String) -> Result<(), String> {
    let task = spawn_request(server, block(&sql)).await;
    tokio::time::timeout(ORD_ANSWER_WITHIN, task)
        .await
        .expect("the block must answer within the deadline")
        .expect("block task")
}

/// The block must be refused with the period-locked answer.
fn assert_period_refused(answer: &Result<(), String>, what: &str) {
    match answer {
        Ok(()) => panic!("{what} applied"),
        Err(message) => assert!(
            is_period_refusal(message),
            "{what}: the refusal must name the period lock or a serialization conflict: {message}"
        ),
    }
}

async fn ids(server: &TestServer, collection: &str) -> Vec<String> {
    server
        .query_text(&format!("SELECT id FROM {collection} ORDER BY id"))
        .await
        .unwrap_or_else(|e| panic!("read {collection}: {e}"))
}

async fn setup_strict(server: &TestServer, periods: &str, entries: &str) {
    for sql in [
        format!(
            "CREATE COLLECTION {periods} (period_key TEXT PRIMARY KEY, status TEXT) \
             WITH (engine='document_strict')"
        ),
        format!(
            "CREATE COLLECTION {entries} (id TEXT PRIMARY KEY, fiscal_period TEXT, amount INT) \
             WITH (engine='document_strict')"
        ),
        format!(
            "ALTER COLLECTION {entries} ADD PERIOD LOCK ON fiscal_period \
             REFERENCES {periods}(period_key) STATUS status \
             ALLOW WRITE WHEN status IN ('OPEN')"
        ),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("run {sql}: {e}"));
    }
}

/// A write into a period that has no row. The reference row does not exist,
/// so the write is refused before it is sequenced. No row applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_writes_into_an_unknown_period_is_refused() {
    let server = TestServer::start().await;
    let periods = "pl_un_periods";
    let entries = name_off("pl_un_entries", &[periods]);
    let side = name_off("pl_un_side", &[periods, entries.as_str()]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    create_side(&server, &side).await;

    let answer = answer_of(
        &server,
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2099-01', 5); \
             INSERT INTO {side} (id, v) VALUES ('w1', 1)"
        ),
    )
    .await;
    match &answer {
        Ok(()) => panic!("a block applied into a period with no row"),
        Err(message) => assert!(
            is_period_refusal(message) || message.to_lowercase().contains("period"),
            "the refusal must name the period: {message}"
        ),
    }
    assert!(ids(&server, &entries).await.is_empty());
    assert!(ids(&server, &side).await.is_empty());
}

/// A point delete of an entry whose period closed after the entry landed. The
/// delete is refused and the entry stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_deletes_an_entry_of_a_closed_period_is_refused() {
    let server = TestServer::start().await;
    let periods = "pl_dl_periods";
    let entries = name_off("pl_dl_entries", &[periods]);
    let side = name_off("pl_dl_side", &[periods, entries.as_str()]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    create_side(&server, &side).await;
    server
        .exec(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 5)"
        ))
        .await
        .expect("seed the entry");
    server
        .exec(&format!(
            "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'"
        ))
        .await
        .expect("close the period");

    let answer = answer_of(
        &server,
        format!(
            "DELETE FROM {entries} WHERE id = 'e1'; \
             INSERT INTO {side} (id, v) VALUES ('w1', 1)"
        ),
    )
    .await;
    assert_period_refused(&answer, "a delete in a closed period");
    assert_eq!(ids(&server, &entries).await, ["e1"]);
    assert!(ids(&server, &side).await.is_empty());
}

/// A predicate update of entries in a closed period. The update resolves its
/// rows first, then writes them. The refusal comes with the period-locked
/// answer, and the amount stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_with_a_predicate_update_in_a_closed_period_is_refused() {
    let server = TestServer::start().await;
    let periods = "pl_pu_periods";
    let entries = name_off("pl_pu_entries", &[periods]);
    let side = name_off("pl_pu_side", &[periods, entries.as_str()]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    create_side(&server, &side).await;
    server
        .exec(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 5)"
        ))
        .await
        .expect("seed the entry");
    server
        .exec(&format!(
            "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'"
        ))
        .await
        .expect("close the period");

    let answer = answer_of(
        &server,
        format!(
            "UPDATE {entries} SET amount = 9 WHERE amount > 0; \
             INSERT INTO {side} (id, v) VALUES ('w1', 1)"
        ),
    )
    .await;
    assert_period_refused(&answer, "a predicate update in a closed period");
    let amounts = server
        .query_text(&format!("SELECT amount FROM {entries} WHERE id = 'e1'"))
        .await
        .unwrap();
    assert_eq!(amounts, ["5"], "a refused block changes no amount");
    assert!(ids(&server, &side).await.is_empty());
}

/// The reference collection is strict. The status read relies on both the
/// control-plane point read and Data Plane Binary Tuple decode answering a
/// normalized row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_strict_reference_collection_judges_the_period() {
    let server = TestServer::start().await;
    let periods = "pl_st_periods";
    let entries = name_off("pl_st_entries", &[periods]);
    let side = name_off("pl_st_side", &[periods, entries.as_str()]);
    server
        .exec(&format!(
            "CREATE COLLECTION {periods} (period_key TEXT PRIMARY KEY, status TEXT) \
             WITH (engine='document_strict')"
        ))
        .await
        .expect("create the strict period collection");
    server
        .exec(&format!(
            "CREATE COLLECTION {entries} (id TEXT PRIMARY KEY, fiscal_period TEXT, amount INT) \
             WITH (engine='document_schemaless')"
        ))
        .await
        .expect("create the entries collection");
    server
        .exec(&format!(
            "ALTER COLLECTION {entries} ADD PERIOD LOCK ON fiscal_period \
             REFERENCES {periods}(period_key) STATUS status \
             ALLOW WRITE WHEN status IN ('OPEN')"
        ))
        .await
        .expect("add the period lock");
    seed_period(&server, periods, "2026-01", "CLOSED").await;
    seed_period(&server, periods, "2026-02", "OPEN").await;
    create_side(&server, &side).await;

    let refused = answer_of(
        &server,
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 5); \
             INSERT INTO {side} (id, v) VALUES ('w1', 1)"
        ),
    )
    .await;
    assert_period_refused(&refused, "a write into a closed strict period");
    assert!(ids(&server, &entries).await.is_empty());

    let applied = answer_of(
        &server,
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e2', '2026-02', 5); \
             INSERT INTO {side} (id, v) VALUES ('w2', 2)"
        ),
    )
    .await;
    assert_eq!(applied, Ok(()), "a write into an open strict period");
    assert_eq!(ids(&server, &entries).await, ["e2"]);
}

/// Both the gated collection and reference collection use `document_strict`
/// Binary Tuple storage. INSERT, point UPDATE (pre-image & post-image),
/// bulk UPDATE, point DELETE, and bulk DELETE all enforce period locks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_gated_and_strict_reference_collections_enforce_insert_update_delete() {
    let server = TestServer::start().await;
    let periods = "pl_both_st_periods";
    let entries = name_off("pl_both_st_entries", &[periods]);
    setup_strict(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    seed_period(&server, periods, "2026-02", "CLOSED").await;

    server
        .exec(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 10)"
        ))
        .await
        .expect("insert into open strict period");

    // Moving an entry's period into a closed strict period must be refused.
    let move_closed = server
        .exec(&format!(
            "UPDATE {entries} SET fiscal_period = '2026-02' WHERE id = 'e1'"
        ))
        .await;
    assert_period_refused(&move_closed, "strict post-image into closed period");

    // Seed an entry in 2026-01 then close 2026-01: stored Binary Tuple now sits
    // in a closed strict period, so point UPDATE, bulk UPDATE, point DELETE, and
    // bulk DELETE must all refuse.
    server
        .exec(&format!(
            "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'"
        ))
        .await
        .expect("close period 2026-01");

    let point_upd = server
        .exec(&format!("UPDATE {entries} SET amount = 99 WHERE id = 'e1'"))
        .await;
    assert_period_refused(&point_upd, "strict point UPDATE on closed period");

    let bulk_upd = server
        .exec(&format!(
            "UPDATE {entries} SET amount = 99 WHERE amount > 0"
        ))
        .await;
    assert_period_refused(&bulk_upd, "strict bulk UPDATE on closed period");

    let point_del = server
        .exec(&format!("DELETE FROM {entries} WHERE id = 'e1'"))
        .await;
    assert_period_refused(&point_del, "strict point DELETE on closed period");

    let bulk_del = server
        .exec(&format!("DELETE FROM {entries} WHERE amount > 0"))
        .await;
    assert_period_refused(&bulk_del, "strict bulk DELETE on closed period");

    let amounts = server
        .query_text(&format!("SELECT amount FROM {entries} WHERE id = 'e1'"))
        .await
        .unwrap();
    assert_eq!(amounts, ["10"]);

    // Reopen and verify strict DELETE succeeds.
    server
        .exec(&format!(
            "UPDATE {periods} SET status = 'OPEN' WHERE period_key = '2026-01'"
        ))
        .await
        .expect("reopen period 2026-01");
    server
        .exec(&format!("DELETE FROM {entries} WHERE id = 'e1'"))
        .await
        .expect("delete in reopened strict period");
    assert!(ids(&server, &entries).await.is_empty());
}

/// `BEGIN; UPDATE periods (close); INSERT entries; COMMIT`, ten rounds. The
/// write follows the own-transaction close in the same block, so every round
/// is refused and neither table changes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_closes_a_period_then_writes_into_it_answers_ten_times() {
    let server = TestServer::start().await;
    let periods = "pl_cw_periods";
    let entries = name_off("pl_cw_entries", &[periods]);
    setup(&server, periods, &entries).await;
    for round in 0..10 {
        let key = format!("2026-{:02}", round + 1);
        seed_period(&server, periods, &key, "OPEN").await;
        let answer = answer_of(
            &server,
            format!(
                "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '{key}'; \
                 INSERT INTO {entries} (id, fiscal_period, amount) \
                 VALUES ('e{round}', '{key}', 5)"
            ),
        )
        .await;
        assert_period_refused(&answer, &format!("round {round}: close then write"));
        let stored = server
            .query_text(&format!("SELECT id FROM {entries} WHERE id = 'e{round}'"))
            .await
            .unwrap();
        let status = server
            .query_text(&format!(
                "SELECT status FROM {periods} WHERE period_key = '{key}'"
            ))
            .await
            .unwrap();
        assert!(stored.is_empty(), "round {round}: refused, entry applied");
        assert_eq!(status, ["OPEN"], "round {round}: refused, period closed");
    }
}

/// Same-transaction close before batch insert, point update, bulk update, and
/// bulk delete must be refused for every shape, leaving both tables unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_that_closes_a_period_then_runs_batch_and_bulk_writes_is_refused() {
    let server = TestServer::start().await;
    let periods = "pl_own_shapes_periods";
    let entries = name_off("pl_own_shapes_entries", &[periods]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    server
        .exec(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('seed', '2026-01', 10)"
        ))
        .await
        .expect("seed open period row");

    let cases = [
        (
            "batch_insert",
            format!(
                "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'; \
                 INSERT INTO {entries} (id, fiscal_period, amount) \
                 VALUES ('b1', '2026-01', 5), ('b2', '2026-01', 6)"
            ),
        ),
        (
            "point_update",
            format!(
                "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'; \
                 UPDATE {entries} SET amount = 99 WHERE id = 'seed'"
            ),
        ),
        (
            "bulk_update",
            format!(
                "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'; \
                 UPDATE {entries} SET amount = amount + 1 WHERE fiscal_period = '2026-01'"
            ),
        ),
        (
            "bulk_delete",
            format!(
                "UPDATE {periods} SET status = 'CLOSED' WHERE period_key = '2026-01'; \
                 DELETE FROM {entries} WHERE fiscal_period = '2026-01'"
            ),
        ),
    ];

    for (label, sql) in cases {
        let answer = answer_of(&server, sql).await;
        assert_period_refused(&answer, label);
        assert_eq!(ids(&server, &entries).await, ["seed"], "{label}: ids");
        let amounts = server
            .query_text(&format!("SELECT amount FROM {entries} WHERE id = 'seed'"))
            .await
            .unwrap();
        assert_eq!(amounts, ["10"], "{label}: amount");
        let status = server
            .query_text(&format!(
                "SELECT status FROM {periods} WHERE period_key = '2026-01'"
            ))
            .await
            .unwrap();
        assert_eq!(status, ["OPEN"], "{label}: period status");
    }
}

/// A name that starts with `prefix` and homes on a vShard whose core, with
/// two cores, differs from the core of every name in `taken`.
fn name_on_other_core(prefix: &str, taken: &[&str]) -> String {
    let cores: Vec<u32> = taken.iter().map(|name| vshard(name) % 2).collect();
    (0..)
        .map(|n| format!("{prefix}{n}"))
        .find(|name| !cores.contains(&(vshard(name) % 2)))
        .expect("a name on the other core")
}

/// Two Data Plane cores: the period row lives on one core and the entries on
/// the other. A write into a closed period is refused with the period-locked
/// answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_block_into_a_closed_period_is_refused_when_the_period_is_on_another_core() {
    let server = TestServer::start_multicores(2).await;
    let periods = "pl_c2_periods";
    let entries = name_on_other_core("pl_c2_entries", &[periods]);
    let side = name_off("pl_c2_side", &[periods, entries.as_str()]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "CLOSED").await;
    seed_period(&server, periods, "2026-02", "OPEN").await;
    create_side(&server, &side).await;

    let refused = answer_of(
        &server,
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 5); \
             INSERT INTO {side} (id, v) VALUES ('w1', 1)"
        ),
    )
    .await;
    assert_period_refused(&refused, "a write into a closed period on another core");
    assert!(ids(&server, &entries).await.is_empty());

    let applied = answer_of(
        &server,
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e2', '2026-02', 5); \
             INSERT INTO {side} (id, v) VALUES ('w2', 2)"
        ),
    )
    .await;
    assert_eq!(
        applied,
        Ok(()),
        "a write into an open period on another core"
    );
    assert_eq!(ids(&server, &entries).await, ["e2"]);
}

/// Guard for the extra read. Two blocks write into one open period at once.
/// The read locks the period row `Shared`, so the blocks do not conflict, and
/// both apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_blocks_that_write_into_one_open_period_both_apply() {
    let server = TestServer::start().await;
    let periods = "pl_sh_periods";
    let entries = name_off("pl_sh_entries", &[periods]);
    let side = name_off("pl_sh_side", &[periods, entries.as_str()]);
    setup(&server, periods, &entries).await;
    seed_period(&server, periods, "2026-01", "OPEN").await;
    create_side(&server, &side).await;

    let sql = |n: u32| {
        block(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e{n}', '2026-01', {n}); \
             INSERT INTO {side} (id, v) VALUES ('w{n}', {n})"
        ))
    };
    let first = spawn_request(&server, sql(1)).await;
    let second = spawn_request(&server, sql(2)).await;
    for (what, task) in [("first", first), ("second", second)] {
        let answer = tokio::time::timeout(ORD_ANSWER_WITHIN, task)
            .await
            .unwrap_or_else(|_| panic!("the {what} block must answer within the deadline"))
            .expect("block task");
        assert_eq!(answer, Ok(()), "the {what} block");
    }
    let stored = ids(&server, &entries).await;
    assert_eq!(stored, ["e1", "e2"]);
}

async fn check_single_collection_writes_across_cores(
    server: &TestServer,
    strict: bool,
    prefix: &str,
) {
    let periods = format!("{prefix}_periods");
    let entries = name_on_other_core(&format!("{prefix}_entries"), &[periods.as_str()]);
    let src = format!("{prefix}_src");
    if strict {
        setup_strict(server, &periods, &entries).await;
    } else {
        setup(server, &periods, &entries).await;
    }
    let engine = if strict {
        "document_strict"
    } else {
        "document_schemaless"
    };
    server
        .exec(&format!(
            "CREATE COLLECTION {src} (id TEXT PRIMARY KEY, fiscal_period TEXT, amount INT) \
             WITH (engine='{engine}')"
        ))
        .await
        .expect("create source collection");
    seed_period(server, &periods, "2026-01", "OPEN").await;
    seed_period(server, &periods, "2026-02", "CLOSED").await;

    // Autocommit single-row insert, batch insert, point update, bulk update,
    // point delete, and bulk delete all succeed when the period is OPEN on the
    // other core.
    for sql in [
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e1', '2026-01', 10)"),
        format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) \
             VALUES ('e2', '2026-01', 20), ('e3', '2026-01', 30)"
        ),
        format!("UPDATE {entries} SET amount = 15 WHERE id = 'e1'"),
        format!("UPDATE {entries} SET amount = amount + 5 WHERE amount >= 20"),
        format!("DELETE FROM {entries} WHERE id = 'e3'"),
        format!("DELETE FROM {entries} WHERE amount = 25"),
        format!("INSERT INTO {src} (id, fiscal_period, amount) VALUES ('m1', '2026-01', 40)"),
        format!("INSERT INTO {entries} SELECT * FROM {src}"),
        format!(
            "MERGE INTO {entries} t USING {src} s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET amount = 45"
        ),
    ] {
        server
            .exec(&sql)
            .await
            .unwrap_or_else(|e| panic!("{prefix}: `{sql}` failed across cores: {e}"));
    }

    // Single-collection BEGIN .. COMMIT (without a side collection) commits
    // across cores for an OPEN period and refuses for a CLOSED period.
    let ok_block = answer_of(
        server,
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('tx1', '2026-01', 50)"),
    )
    .await;
    assert_eq!(ok_block, Ok(()), "{prefix}: single-table open block");

    let closed_block = answer_of(
        server,
        format!("INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('tx2', '2026-02', 60)"),
    )
    .await;
    assert_period_refused(
        &closed_block,
        &format!("{prefix}: single-table closed block"),
    );

    let closed_auto = server
        .exec(&format!(
            "INSERT INTO {entries} (id, fiscal_period, amount) VALUES ('e_cl', '2026-02', 70)"
        ))
        .await;
    assert_period_refused(&closed_auto, &format!("{prefix}: autocommit closed insert"));

    assert_eq!(
        server
            .query_rows(&format!("SELECT id, amount FROM {entries} ORDER BY id"))
            .await
            .expect("select committed cross-core rows"),
        [["e1", "15"], ["m1", "45"], ["tx1", "50"]]
    );
}

/// Two Data Plane cores: plain autocommit writes (point, batch, bulk,
/// INSERT..SELECT, MERGE) and single-collection `BEGIN .. COMMIT` blocks
/// against a period-locked collection whose reference table lives on the other
/// core must admit OPEN periods and refuse CLOSED periods.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn autocommit_and_single_table_block_enforce_period_lock_across_cores() {
    let server = TestServer::start_multicores(2).await;
    check_single_collection_writes_across_cores(&server, true, "pl_c2_auto_st").await;
    check_single_collection_writes_across_cores(&server, false, "pl_c2_auto_sl").await;
}
