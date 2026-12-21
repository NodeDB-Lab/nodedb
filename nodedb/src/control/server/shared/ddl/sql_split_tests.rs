use super::*;

#[test]
fn a_comma_or_paren_inside_a_string_never_splits() {
    assert_eq!(
        split_values("jsonb_build_object('k', 'a),b'), f('x, y'), 'it''s'").expect("splits"),
        vec!["jsonb_build_object('k', 'a),b')", " f('x, y')", " 'it''s'"]
    );
    assert_eq!(
        split_values("$$a, b)$$, \"col,x\", 1 /* c, ) */, 2 -- , x\n").expect("splits"),
        vec!["$$a, b)$$", " \"col,x\"", " 1 /* c, ) */", " 2 -- , x\n"]
    );
    assert_eq!(
        split_values("amount DECIMAL(10, 2), name TEXT").expect("splits"),
        vec!["amount DECIMAL(10, 2)", " name TEXT"]
    );
}

#[test]
fn value_tuples_split_on_top_level_parentheses() {
    let tuples = split_value_tuples(
        "('a', 1), ('b)(', f(2, 3)) ,('it''s', ARRAY[1]), (jsonb_build_object('k', 'a),b'))",
    )
    .expect("four rows");
    assert_eq!(
        tuples,
        vec![
            "'a', 1",
            "'b)(', f(2, 3)",
            "'it''s', ARRAY[1]",
            "jsonb_build_object('k', 'a),b')"
        ]
    );
}

#[test]
fn malformed_value_tuples_are_refused() {
    for input in [
        "",
        "('a'), ",
        "('a') ('b')",
        "('a'",
        "('a') ON CONFLICT",
        "('unterminated)",
    ] {
        assert!(split_value_tuples(input).is_err(), "{input}");
    }
}
