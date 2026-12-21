use super::*;

#[test]
fn generated_collection_scan_quotes_identifier() {
    let sql = build_select_sql(&CopyToSource::Collection(
        "orders\"; DELETE FROM audit_log; --".to_string(),
    ))
    .expect("collection scan SQL builds");

    assert_eq!(
        sql,
        "SELECT * FROM \"orders\"\"; DELETE FROM audit_log; --\""
    );
}

#[test]
fn query_source_is_not_reconstructed() {
    let query = "SELECT * FROM safe_source WHERE note = 'literal'".to_string();
    assert_eq!(
        build_select_sql(&CopyToSource::Query(query.clone())).expect("query SQL builds"),
        query
    );
}
