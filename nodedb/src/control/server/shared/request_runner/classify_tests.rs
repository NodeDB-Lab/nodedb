use super::*;

#[test]
fn crdt_apply_opens_implicit_txn_even_after_comments() {
    assert!(statement_opens_implicit_txn(
        "/* comment */ SELECT crdt_apply('c', 'k', 'aa')"
    ));
    assert!(statement_opens_implicit_txn(
        "SELECT  crdt_apply ('c', 'k', 'aa')"
    ));
    assert!(!statement_opens_implicit_txn("SELECT crdt_state('c', 'k')"));
}

#[test]
fn set_and_plain_reads_do_not_open_implicit_txn() {
    assert!(!statement_opens_implicit_txn(
        "SET statement_timeout = '5s'"
    ));
    assert!(!statement_opens_implicit_txn("SET TENANT = 'acme'"));
    assert!(!statement_opens_implicit_txn(
        "SELECT 'INSERT' AS op, 1 AS x"
    ));
    assert!(!statement_opens_implicit_txn("SHOW COLLECTIONS"));
    assert!(!statement_opens_implicit_txn(
        "MATCH (x)-[:l]->(y) IN 'g' RETURN x"
    ));
    assert!(!statement_opens_implicit_txn(
        "GRAPH NEIGHBORS IN 'g' OF 'a'"
    ));
    assert!(!statement_opens_implicit_txn(
        "WITH cte AS (SELECT 1) SELECT * FROM cte"
    ));
}

#[test]
fn writes_and_cte_writes_open_implicit_txn() {
    assert!(statement_opens_implicit_txn("INSERT INTO t VALUES (1)"));
    assert!(statement_opens_implicit_txn("CREATE COLLECTION c"));
    assert!(statement_opens_implicit_txn(
        "GRAPH INSERT EDGE IN 'g' FROM 'a' TO 'b' TYPE 'l'"
    ));
    assert!(statement_opens_implicit_txn("MOVE TENANT t1 TO node2"));
    assert!(!statement_opens_implicit_txn("MOVE FORWARD 1 IN cur"));
    assert!(statement_opens_implicit_txn(
        "WITH cte AS (INSERT INTO t VALUES (1) RETURNING id) SELECT * FROM cte"
    ));
}

#[test]
fn discard_classification_handles_comments_and_spacing() {
    assert!(is_discard_all("DISCARD ALL"));
    assert!(is_discard_all("/* reset */ discard\n  all ;"));
    assert!(is_session_reset_statement("/* x */ DISCARD  ALL"));
    assert!(is_session_reset_statement("/* x */ USE DATABASE d2"));
    assert!(!is_discard_all("DISCARD PLANS"));
    assert!(!is_session_reset_statement("DISCARD PLANS"));
}

#[test]
fn simple_dml_write_without_read_rejects_selects_and_reads() {
    assert!(is_simple_dml_write_without_read(
        "UPDATE ti_other SET v = 'new' WHERE v = 'old'"
    ));
    assert!(is_simple_dml_write_without_read("TRUNCATE ti_other"));
    assert!(!is_simple_dml_write_without_read("SELECT v FROM ti_other"));
    assert!(!is_simple_dml_write_without_read(
        "INSERT INTO a SELECT * FROM b"
    ));
    assert!(!is_simple_dml_write_without_read(
        "UPDATE a SET x = s.x FROM s WHERE a.id = s.id"
    ));
}
