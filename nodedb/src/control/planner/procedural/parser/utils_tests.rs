use super::super::super::tokenizer::tokenize;
use super::*;

#[test]
fn collected_sql_keeps_its_source_spelling() {
    let tokens =
        tokenize("INSERT INTO t (id, v) VALUES ('it''s', 1.5e3::float) WHERE a>=1 AND b||c <> d;")
            .expect("tokenize");
    let mut pos = 0;
    assert_eq!(
        collect_raw_sql_until(&tokens, &mut pos, &[Token::Semicolon]),
        "INSERT INTO t (id, v) VALUES ('it''s', 1.5e3::float) WHERE a>=1 AND b||c <> d"
    );
    assert_eq!(tokens.get(pos), Some(&Token::Semicolon));
}

#[test]
fn collected_sql_ends_at_its_last_code_token() {
    let tokens =
        tokenize("DELETE FROM t /* keep */ WHERE id = 1 -- trailing\n;").expect("tokenize");
    let mut pos = 0;
    assert_eq!(
        collect_raw_sql_until(&tokens, &mut pos, &[Token::Semicolon]),
        "DELETE FROM t /* keep */ WHERE id = 1"
    );
}
