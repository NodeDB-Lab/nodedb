use super::is_neutral_ddl_statement;

#[test]
fn recognizes_text_and_typed_router_statements() {
    for sql in [
        "CREATE ROLE analyst",
        "DROP ROLE analyst",
        "ALTER USER alice WITH PASSWORD 'pw'",
        "CREATE API KEY k1 FOR USER alice",
        "CREATE SERVICE ACCOUNT svc1",
        "CREATE TOPIC events",
        "PUBLISH TO events '{\"ok\":true}'",
        "REFRESH MATERIALIZED VIEW mv_sales",
        "CREATE SORTED INDEX idx ON scores (val DESC) KEY id",
        "CREATE COLLECTION users (id TEXT PRIMARY KEY)",
        "CREATE CREDENTIAL c1 (TYPE 'bearer', TOKEN 'tok')",
        "CALL my_proc()",
        "CREATE PROCEDURE p() AS BEGIN DECLARE x INT := 0; END",
        "GRAPH NEIGHBORS OF 'a' IN 'edges'",
        "MATCH (n:Person) RETURN n",
        "SEARCH docs USING FUSION(query => 'rust')",
        "INSERT INTO docs { id: 'a' }",
        "UPSERT INTO docs (id) VALUES ('a')",
        "SELECT * FROM TOPK(idx, 5)",
        "SELECT VERIFY_AUDIT_CHAIN()",
    ] {
        assert!(
            is_neutral_ddl_statement(sql),
            "expected router match: {sql}"
        );
    }
}

#[test]
fn excludes_planned_queries_and_vector_search_rewrite() {
    for sql in [
        "",
        "SELECT 1",
        "SELECT * FROM docs WHERE note = 'CREATE ROLE x'",
        "INSERT INTO docs (id, name) VALUES ('a', 'alice')",
        "SEARCH docs USING VECTOR(emb, '[0.1, 0.2]') 'rust'",
    ] {
        assert!(
            !is_neutral_ddl_statement(sql),
            "unexpected router match: {sql}"
        );
    }
}
