use super::*;

fn routed(sql: &str) -> Option<String> {
    parse_drop_index(sql).map(|(index_name, _, _)| index_name)
}

#[test]
fn drop_index_with_an_empty_tail_or_on_collection_takes_the_router_path() {
    assert_eq!(routed("DROP INDEX x").as_deref(), Some("x"));
    assert_eq!(routed("DROP INDEX x;").as_deref(), Some("x"));
    assert_eq!(routed("DROP INDEX IF EXISTS x ON t").as_deref(), Some("x"));
    assert_eq!(routed("DROP INDEX x ON t;").as_deref(), Some("x"));
}

#[test]
fn drop_index_unquotes_mixed_case_and_spaced_names() {
    assert_eq!(routed("DROP INDEX \"t_a\"").as_deref(), Some("t_a"));
    assert_eq!(
        routed("DROP INDEX IF EXISTS \"Mixed\"").as_deref(),
        Some("Mixed")
    );
    assert_eq!(
        routed("DROP INDEX \"with space\"").as_deref(),
        Some("with space")
    );
    assert_eq!(
        routed("DROP INDEX \"a\"\"b\" ON \"my coll\";").as_deref(),
        Some("a\"b")
    );
    assert_eq!(routed("DROP UNIQUE INDEX \"u_b\"").as_deref(), None);
}

#[test]
fn drop_index_with_any_other_tail_goes_to_the_sql_planner() {
    assert_eq!(routed("DROP INDEX x CASCADE"), None);
    assert_eq!(routed("DROP INDEX x RESTRICT"), None);
    assert_eq!(routed("DROP INDEX x ON t CASCADE"), None);
    assert_eq!(routed("DROP INDEX x FOR SYSTEM_TIME AS OF 5"), None);
}
