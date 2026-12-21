use super::*;

#[test]
fn only_a_possible_write_or_copy_is_tokenized() {
    assert!(may_lead_with_write_or_copy("INSERT INTO T { ID: 1 }"));
    assert!(may_lead_with_write_or_copy(
        "  UPSERT INTO T (A) VALUES (1)"
    ));
    assert!(may_lead_with_write_or_copy("COPY T FROM STDIN"));
    assert!(may_lead_with_write_or_copy(
        "-- NOTE\nINSERT INTO T { ID: 1 }"
    ));
    assert!(may_lead_with_write_or_copy("/* NOTE */ COPY T FROM STDIN"));
    assert!(!may_lead_with_write_or_copy("SELECT * FROM T"));
    assert!(!may_lead_with_write_or_copy("INSERTED"));
    assert!(!may_lead_with_write_or_copy("COPYRIGHT"));
    assert!(!may_lead_with_write_or_copy(""));
}

#[test]
fn copy_from_is_routed_on_the_clause_after_the_collection() {
    assert!(is_copy_from(&RouteTokens::new("COPY orders FROM STDIN")));
    assert!(!is_copy_from(&RouteTokens::new(
        "COPY (SELECT 'x FROM y') TO STDOUT"
    )));
}

#[test]
fn object_literal_writes_are_routed_on_the_brace_after_the_collection() {
    let insert = RouteTokens::new("INSERT INTO docs { id: 'a' }");
    assert!(is_object_literal_write(&insert, "INSERT"));
    assert!(!is_object_literal_write(&insert, "UPSERT"));
    // A brace inside a literal is data.
    assert!(!is_object_literal_write(
        &RouteTokens::new("INSERT INTO docs (body) VALUES ('{ }')"),
        "INSERT"
    ));
    assert!(is_object_literal_write(
        &RouteTokens::new("upsert into docs {id: 'a'}"),
        "UPSERT"
    ));
    assert!(is_object_literal_write(
        &RouteTokens::new("INSERT INTO docs [{ id: 'a' }, { id: 'b' }]"),
        "INSERT"
    ));
    assert!(is_object_literal_write(
        &RouteTokens::new("UPSERT INTO docs [{ id: 'a' }, { id: 'b' }]"),
        "UPSERT"
    ));
}

#[test]
fn upsert_values_is_routed_on_a_top_level_values_clause() {
    assert!(is_upsert_values(&RouteTokens::new(
        "UPSERT INTO docs (id, n) VALUES ('a', 1)"
    )));
    // `VALUES` inside a string literal is data.
    assert!(!is_upsert_values(&RouteTokens::new(
        "UPSERT INTO docs SELECT 'VALUES' AS id"
    )));
}
