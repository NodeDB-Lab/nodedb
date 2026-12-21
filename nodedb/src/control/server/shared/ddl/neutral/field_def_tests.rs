use super::parse_define_event_sql;

#[test]
fn parse_define_event_handles_extra_whitespace_and_case_when() {
    let sql = "  DEFINE   EVENT  \"MyEv\"  ON  \"SrcColl\"  WHEN  INSERT OR UPDATE  THEN  INSERT INTO dst (id, tag) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'new' ELSE 'old' END)  ";
    let (event, coll, when, then) = parse_define_event_sql(sql).expect("valid DEFINE EVENT");
    assert_eq!(event, "MyEv");
    assert_eq!(coll, "SrcColl");
    assert_eq!(when, "INSERT OR UPDATE");
    assert_eq!(
        then,
        "INSERT INTO dst (id, tag) VALUES ($document_id, CASE WHEN $operation = 'INSERT' THEN 'new' ELSE 'old' END)"
    );
}

#[test]
fn parse_define_event_rejects_missing_clauses() {
    assert!(parse_define_event_sql("DEFINE EVENT bad ON").is_err());
    assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN INSERT").is_err());
    assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN THEN SELECT 1").is_err());
    assert!(parse_define_event_sql("DEFINE EVENT e ON c WHEN INSERT THEN   ").is_err());
}

#[test]
fn the_clause_text_starts_after_the_fifth_token() {
    let sql = "DEFINE   FIELD  é ON  café   TYPE int";
    let parts: Vec<&str> = sql.split_whitespace().collect();
    assert_eq!(super::after_token(sql, parts[4]), "TYPE int");
}
