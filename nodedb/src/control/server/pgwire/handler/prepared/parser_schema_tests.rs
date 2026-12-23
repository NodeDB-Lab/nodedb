use super::*;

#[test]
fn count_placeholders_basic() {
    assert_eq!(count_placeholders("SELECT $1, $2, $3"), 3);
    assert_eq!(count_placeholders("SELECT 1"), 0);
    assert_eq!(count_placeholders("WHERE id = $1 AND name = $1"), 1);
}

#[test]
fn transaction_control_routes_through_execute_sql() {
    for sql in [
        "COMMIT AND CHAIN",
        "END AND CHAIN",
        "ROLLBACK AND CHAIN",
        "ABORT AND CHAIN",
        "BEGIN",
        "begin;",
        "START TRANSACTION",
        "COMMIT",
        "END",
        "ROLLBACK",
        "abort",
        "SAVEPOINT s1",
        "RELEASE SAVEPOINT s1",
        "ROLLBACK TO SAVEPOINT s1",
        "rollback to s1",
        "ROLLBACK TRANSACTION",
        "ROLLBACK WORK TO SAVEPOINT s1",
        "ABORT WORK",
        "COMMIT WORK",
        "END TRANSACTION;",
        "BEGIN WORK",
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED, READ ONLY",
        "RELEASE s1",
    ] {
        assert!(
            is_dsl_statement(sql),
            "{sql} must route through execute_sql"
        );
        assert!(
            is_transaction_control_sql(sql),
            "{sql} must pass the aborted-block Parse gate"
        );
    }
    for sql in [
        "DISCARD ALL",
        "/* c */ DISCARD  ALL;",
        "discard plans",
        "DISCARD SEQUENCES",
        "DISCARD TEMP",
        "discard temporary",
    ] {
        assert!(
            is_dsl_statement(sql),
            "{sql} must route through execute_sql"
        );
        assert!(
            !is_transaction_control_sql(sql),
            "{sql} must remain blocked by the aborted-block Parse gate"
        );
    }
    assert!(!is_dsl_statement("SELECT 1"));
    assert!(!is_dsl_statement("BEGINNING"));
}

#[test]
fn count_placeholders_malformed_body_unaffected() {
    assert_eq!(count_placeholders("SELECT $"), 0);
    assert_eq!(count_placeholders("SELECT $abc"), 0);
}

#[test]
fn count_placeholders_bounded_against_absurd_index() {
    // Must not attempt a `Vec` sized off an attacker-controlled index
    // downstream — the shared scanner refuses to track it at all.
    assert_eq!(count_placeholders("SELECT $99999999999999"), 0);
    assert_eq!(count_placeholders("SELECT $65536"), 0);
    assert_eq!(count_placeholders("SELECT $65535"), 65535);
}

#[test]
fn router_text_ddl_and_session_statements_classify_as_dsl() {
    for sql in [
        "CREATE ROLE analyst",
        "ALTER USER alice WITH PASSWORD 'secret'",
        "CREATE API KEY k1 FOR USER alice",
        "CREATE SERVICE ACCOUNT bot_acct",
        "CREATE TOPIC audit_events",
        "PUBLISH TO audit_events '{\"ok\":true}'",
        "REFRESH MATERIALIZED VIEW mv_orders",
        "CREATE SORTED INDEX sidx ON items (score DESC) KEY id",
        "CALL my_proc(1, 'x')",
        "USE DATABASE analytics",
        "LISTEN chan_a",
        "NOTIFY chan_a, 'hi'",
        "UNLISTEN chan_a",
        "SET client_encoding = 'UTF8'",
        "RESET client_encoding",
        "PREPARE q AS SELECT 1",
        "EXECUTE q",
        "DEALLOCATE q",
        "EXPLAIN SELECT 1",
        "/* comment */ DECLARE cur CURSOR FOR SELECT 1",
        "FETCH 1 FROM cur",
        "CLOSE cur",
        "LIVE SELECT * FROM items",
        "KILL 42",
        "SHOW CONNECTIONS",
        "CREATE TEMPORARY TABLE tmp_items (id INT)",
    ] {
        assert!(is_dsl_statement(sql), "{sql} must be recognized");
    }

    for sql in [
        "USE DATABASE analytics",
        "LISTEN chan_a",
        "NOTIFY chan_a",
        "UNLISTEN *",
        "SET work_mem = '64MB'",
        "RESET ALL",
        "PREPARE s1 AS SELECT 1",
        "EXECUTE s1",
        "DEALLOCATE ALL",
        "EXPLAIN SELECT * FROM items",
        "DECLARE c CURSOR FOR SELECT 1",
        "FETCH NEXT FROM c",
        "CLOSE ALL",
        "LIVE SELECT * FROM items",
        "CANCEL LIVE SELECT 1",
        "KILL 7",
    ] {
        assert!(
            is_session_control_statement(sql),
            "{sql} must be classified as session control"
        );
    }
    assert!(!is_session_control_statement("CANCEL TRANSACTION"));
    assert!(!is_session_control_statement("CANCEL 42"));

    for sql in [
        "SELECT 1",
        "SELECT * FROM items WHERE note = 'SET x = 1'",
        "SEARCH items USING VECTOR(emb, '[0.1, 0.2]') 'rust'",
        "INSERT INTO items (id, val) VALUES ('a', 1)",
        "BEGINNING",
    ] {
        assert!(!is_dsl_statement(sql), "{sql} must not be DSL passthrough");
    }
}
