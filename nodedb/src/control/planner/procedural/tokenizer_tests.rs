use super::*;

#[test]
fn tokenize_simple_if() {
    let tokens = tokenize("IF x > 0 THEN RETURN 1; END IF;").unwrap();
    assert_eq!(tokens[0], Token::If);
    assert_eq!(tokens[1], Token::Ident("x".into()));
    // '>' is captured as Ident(">")
    assert!(tokens.contains(&Token::Then));
    assert!(tokens.contains(&Token::Return));
    assert!(tokens.contains(&Token::EndIf));
}

#[test]
fn tokenize_begin_end() {
    let tokens = tokenize("BEGIN RETURN 42; END").unwrap();
    assert_eq!(tokens[0], Token::Begin);
    assert_eq!(tokens[1], Token::Return);
    assert_eq!(tokens[2], Token::NumberLit("42".into()));
    assert_eq!(tokens[3], Token::Semicolon);
    assert_eq!(tokens[4], Token::End);
}

#[test]
fn tokenize_declare() {
    let tokens = tokenize("DECLARE x INT := 0;").unwrap();
    assert_eq!(tokens[0], Token::Declare);
    assert_eq!(tokens[1], Token::Ident("x".into()));
    assert_eq!(tokens[2], Token::Ident("INT".into()));
    assert_eq!(tokens[3], Token::Assign);
    assert_eq!(tokens[4], Token::NumberLit("0".into()));
    assert_eq!(tokens[5], Token::Semicolon);
}

#[test]
fn tokenize_string_literal() {
    let tokens = tokenize("RETURN 'hello world';").unwrap();
    assert_eq!(tokens[0], Token::Return);
    assert_eq!(tokens[1], Token::StringLit("hello world".into()));
    assert_eq!(tokens[2], Token::Semicolon);
}

#[test]
fn tokenize_escaped_string() {
    let tokens = tokenize("RETURN 'it''s';").unwrap();
    assert_eq!(tokens[1], Token::StringLit("it's".into()));
}

#[test]
fn opaque_regions_do_not_emit_procedural_keywords() {
    let tokens = tokenize("\"RETURN END\" $$ IF THEN $$ $tag$ LOOP END $tag$ $雪$ RETURN $雪$ /* outer RETURN /* inner IF */ END */").expect("tokenize");
    assert!(tokens.iter().all(|token| !matches!(
        token,
        Token::Return | Token::End | Token::If | Token::Then | Token::Loop
    )));
    assert_eq!(tokens.len(), 5);
}

#[test]
fn line_comment_preserves_newline_and_unterminated_dollar_quote_rejects() {
    let tokens = tokenize("RETURN 1 -- note\n + 2;").expect("tokenize");
    assert!(
        tokens.iter().any(|token| {
            matches!(token, Token::SqlFragment(fragment) if fragment == "-- note\n")
        })
    );
    assert!(tokenize("RETURN $$ unterminated").is_err());
    assert!(tokenize("RETURN $tag$ unterminated").is_err());
}

#[test]
fn tokenize_unicode_escaped_string_literal() {
    let tokens = tokenize("RETURN '雪''猫';").expect("tokenize");
    assert_eq!(tokens[1], Token::StringLit("雪'猫".into()));
}

#[test]
fn tokenize_unicode_and_dollar_identifier_as_single_tokens() {
    let tokens = tokenize("RETURN αx + x$y;").expect("tokenize");
    assert_eq!(tokens[1], Token::Ident("αx".into()));
    assert_eq!(tokens[3], Token::Ident("x$y".into()));
}

#[test]
fn tokenize_while_loop() {
    let tokens = tokenize("WHILE i < 10 LOOP i := i + 1; END LOOP;").unwrap();
    assert_eq!(tokens[0], Token::While);
    assert!(tokens.contains(&Token::Loop));
    assert!(tokens.contains(&Token::Assign));
    assert!(tokens.contains(&Token::EndLoop));
}

#[test]
fn tokenize_for_loop() {
    let tokens = tokenize("FOR i IN 1..10 LOOP BREAK; END LOOP;").unwrap();
    assert_eq!(tokens[0], Token::For);
    assert!(tokens.contains(&Token::In));
    assert!(tokens.contains(&Token::DotDot));
    assert!(tokens.contains(&Token::Break));
    assert!(tokens.contains(&Token::EndLoop));
}

#[test]
fn each_token_spans_its_source_text() {
    let input = "IF x>=1 THEN RETURN 'it''s'::text; END IF;";
    let tokens = tokenize(input).expect("tokenize");
    assert_eq!(tokens.source_of(1, 4), Some("x>=1"));
    let semicolon = tokens
        .iter()
        .position(|token| *token == Token::Semicolon)
        .expect("a semicolon");
    assert_eq!(tokens.source_of(7, semicolon - 1), Some("'it''s'::text"));
    assert_eq!(tokens.source_of(0, tokens.len() - 1), Some(input));
    assert_eq!(tokens.source_of(0, tokens.len()), None);
}

#[test]
fn tokenize_dml_detected() {
    let tokens = tokenize("INSERT INTO users VALUES (1);").unwrap();
    assert_eq!(tokens[0], Token::Insert);
}

#[test]
fn tokenize_comment_skipped() {
    let tokens = tokenize("RETURN 1; -- this is a comment\nRETURN 2;").unwrap();
    assert_eq!(
        tokens.iter().filter(|t| matches!(t, Token::Return)).count(),
        2
    );
}

#[test]
fn return_variable_named_query_is_not_return_query() {
    let var_tokens = tokenize("RETURN query;").expect("tokenize var");
    assert_eq!(
        &*var_tokens,
        &[
            Token::Return,
            Token::Ident("query".into()),
            Token::Semicolon
        ]
    );

    let expr_tokens = tokenize("RETURN query + 1;").expect("tokenize expr");
    assert_eq!(expr_tokens[0], Token::Return);
    assert_eq!(expr_tokens[1], Token::Ident("query".into()));

    let stmt_tokens = tokenize("RETURN QUERY SELECT 1;").expect("tokenize stmt");
    assert_eq!(stmt_tokens[0], Token::ReturnQuery);
    assert_eq!(stmt_tokens[1], Token::Ident("SELECT".into()));

    let subq_tokens = tokenize("RETURN QUERY (SELECT 1);").expect("tokenize subq");
    assert_eq!(subq_tokens[0], Token::ReturnQuery);
}

/// A comment between `RETURN QUERY` and its statement changes nothing.
#[test]
fn return_query_reads_past_comments() {
    for sql in [
        "RETURN QUERY /* c */ SELECT 1;",
        "RETURN QUERY -- c\n SELECT 1;",
        "RETURN QUERY/* a /* b */ */(SELECT 1);",
        "RETURN QUERY with t AS (SELECT 1) SELECT * FROM t;",
        "RETURN QUERY GRAPH TRAVERSE FROM 'a' DEPTH 2;",
        "RETURN QUERY CALL refresh_totals();",
        "RETURN QUERY EXPLAIN SELECT 1;",
        "RETURN QUERY DESCRIBE orders;",
    ] {
        let tokens = tokenize(sql).expect("tokenize");
        assert_eq!(tokens[0], Token::ReturnQuery, "{sql}");
    }
}

/// An operator word after a variable named `query` continues the expression.
#[test]
fn an_operator_word_after_query_is_an_expression() {
    for sql in [
        "RETURN query IS NULL;",
        "RETURN query AND x;",
        "RETURN query /* c */ + 1;",
    ] {
        let tokens = tokenize(sql).expect("tokenize");
        assert_eq!(tokens[0], Token::Return, "{sql}");
        assert_eq!(tokens[1], Token::Ident("query".into()), "{sql}");
    }
}
