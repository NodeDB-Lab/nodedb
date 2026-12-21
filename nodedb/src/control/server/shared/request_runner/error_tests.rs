use super::*;

#[test]
fn format_statement_at_includes_number_and_position() {
    let sql = "SELECT 1; SELECT * FROM missing";
    let at = StatementAt::of(1, 2).expect("statement 2 of 2");
    let msg = format_statement_at(Some(at), sql, "collection 'missing' not found");
    assert_eq!(
        msg,
        "statement 2 of 2 (at char 11): collection 'missing' not found"
    );
}

#[test]
fn format_statement_at_none_leaves_message_untouched() {
    assert_eq!(
        format_statement_at(None, "SELECT 1", "syntax error"),
        "syntax error"
    );
}
