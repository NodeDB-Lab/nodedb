use super::{extract_explain_inner_sql, is_explain_plan};

#[test]
fn extract_explain_inner_sql_handles_case_and_analyze() {
    assert_eq!(
        extract_explain_inner_sql("EXPLAIN SELECT * FROM t"),
        Some("SELECT * FROM t")
    );
    assert_eq!(
        extract_explain_inner_sql("explain SELECT * FROM t"),
        Some("SELECT * FROM t")
    );
    assert_eq!(
        extract_explain_inner_sql("ExPlAiN\t  select 1"),
        Some("select 1")
    );
    assert_eq!(
        extract_explain_inner_sql("explain analyze SELECT 1"),
        Some("SELECT 1")
    );
    assert_eq!(
        extract_explain_inner_sql("EXPLAIN ANALYZE\nSELECT 1"),
        Some("SELECT 1")
    );
    assert_eq!(
        extract_explain_inner_sql("explain analyze_col"),
        Some("analyze_col")
    );
    assert_eq!(extract_explain_inner_sql("EXPLAIN "), None);
    assert_eq!(extract_explain_inner_sql("EXPLAIN ANALYZE "), None);
    assert_eq!(extract_explain_inner_sql("EXPLAINED SELECT 1"), None);
    assert_eq!(extract_explain_inner_sql("SELECT 1"), None);
}

#[test]
fn is_explain_plan_excludes_ddl_explain_variants() {
    assert!(is_explain_plan("explain SELECT 1"));
    assert!(is_explain_plan("EXPLAIN analyze SELECT 1"));
    assert!(!is_explain_plan("EXPLAIN TIERS ON coll"));
    assert!(!is_explain_plan(
        "explain permission READ ON coll FOR AUTH USER 'u'"
    ));
    assert!(!is_explain_plan("explain scope FOR AUTH USER 'u'"));
    assert!(!is_explain_plan("EXPLAINED SELECT 1"));
}
