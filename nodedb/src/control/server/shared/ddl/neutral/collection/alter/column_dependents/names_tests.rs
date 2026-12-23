// SPDX-License-Identifier: BUSL-1.1

use nodedb_query::expr::{BinaryOp, SqlExpr};

use super::*;

#[test]
fn text_names_bare_qualified_quoted_and_subquery_columns() {
    for text in [
        "code > 0",
        "NEW.code <> ''",
        "items.code IS NOT NULL",
        "\"Code\" = 'a'",
        "EXISTS (SELECT 1 FROM other WHERE other.id = code)",
        "lower(code) = 'a'",
        "code IN ('a', 'b')",
        "owner = $auth.id AND code = 'x'",
        "doc_get(new_value, '$.code')",
        "$$ SELECT code $$",
    ] {
        assert!(text_names_column(text, "code"), "{text}");
    }
}

#[test]
fn literals_comments_functions_and_session_fields_name_nothing() {
    for (text, column) in [
        ("name = 'code' AND postcode > 0", "code"),
        ("a = 1 -- code", "code"),
        ("a = 1 /* code */", "code"),
        ("length(name) > 0", "length"),
        ("owner = $auth.username", "username"),
        ("", "code"),
    ] {
        assert!(!text_names_column(text, column), "{text}");
    }
}

#[test]
fn text_that_does_not_tokenize_names_every_column() {
    assert!(text_names_column("a = 'unterminated", "code"));
    assert!(text_names_identifier("a = 'unterminated", "items"));
    assert!(text_names_row_field("a = 'unterminated", "code"));
    assert!(text_has_wildcard("SELECT 'unterminated"));
}

#[test]
fn a_name_with_punctuation_is_found_in_unquoted_text() {
    assert!(text_names_column("unit-price > 0", "unit-price"));
}

#[test]
fn row_fields_need_the_new_or_old_qualifier() {
    let body = "BEGIN INSERT INTO log (id, code) VALUES (NEW.id, 'x'); END";
    assert!(!text_names_row_field(body, "code"));
    assert!(text_names_row_field(body, "id"));
    assert!(text_names_row_field("BEGIN SET @a = old.code; END", "code"));
}

#[test]
fn foreign_text_must_name_the_collection_and_the_column() {
    let body = "BEGIN INSERT INTO items (code) VALUES ('x'); END";
    assert!(text_names_column_of(body, "items", "code"));
    assert!(!text_names_column_of(body, "orders", "code"));
}

#[test]
fn wildcard_is_a_projection_star_only() {
    assert!(text_has_wildcard("SELECT * FROM items"));
    assert!(text_has_wildcard("SELECT id, i.* FROM items i"));
    assert!(!text_has_wildcard("SELECT COUNT(*) FROM items"));
    assert!(!text_has_wildcard("SELECT qty * price FROM items"));
}

#[test]
fn paths_match_on_their_root() {
    for path in ["code", "$.code", "$code", "Code[]", "code.tier"] {
        assert!(path_names_column(path, "code"), "{path}");
    }
    assert!(!path_names_column("meta.code", "code"));
}

#[test]
fn expression_trees_name_current_and_old_columns() {
    let tree = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::OldColumn("status".into())),
        op: BinaryOp::NotEq,
        right: Box::new(SqlExpr::Column("items.qty".into())),
    };
    assert!(expr_names_column(&tree, "status"));
    assert!(expr_names_column(&tree, "qty"));
    assert!(!expr_names_column(&tree, "other"));

    let stored = sonic_rs::to_string(&tree).expect("tree serializes");
    assert!(stored_tree_names_column(&stored, "status"));
    assert!(!stored_tree_names_column(&stored, "left"));
    assert!(stored_tree_names_column("status + 1", "status"));
}
