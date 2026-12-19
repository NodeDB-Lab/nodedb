// SPDX-License-Identifier: BUSL-1.1

//! SQL command parsers for FCM push administration statements.

use super::super::result::DdlError;

/// Default row cap for `SHOW PUSH DEVICES`, `SHOW PUSH DELIVERIES`, and `REQUEUE PUSH DLQ`.
pub(crate) const DEFAULT_PUSH_LIST_LIMIT: usize = 100;
/// Maximum row cap accepted by `SHOW PUSH ... LIMIT N` and `REQUEUE PUSH DLQ LIMIT N`.
pub(crate) const MAX_PUSH_LIST_LIMIT: usize = 1000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CreatePushProviderCmd {
    pub provider: String,
    pub service_account_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShowPushDevicesCmd {
    pub user_id: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShowPushDeliveriesCmd {
    pub status: Option<String>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TestPushTargetCmd {
    User(String),
    Token(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TestPushCmd {
    pub target: TestPushTargetCmd,
    pub title: String,
    pub body: String,
    pub data_json: Option<String>,
}

fn syntax_err(msg: impl Into<String>) -> DdlError {
    DdlError::new("42601", msg)
}

/// Skip leading ASCII whitespace, `--` line comments, and nestable `/* ... */`
/// block comments.
fn skip_leading_comments_and_ws(mut input: &str) -> &str {
    loop {
        input = input.trim_start();
        if let Some(after) = input.strip_prefix("--") {
            input = match after.find('\n') {
                Some(idx) => &after[idx + 1..],
                None => "",
            };
            continue;
        }
        if let Some(after) = input.strip_prefix("/*") {
            let bytes = after.as_bytes();
            let mut i = 0;
            let mut depth = 1usize;
            while i + 1 < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes[i + 1] == b'*' {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            input = if depth == 0 { &after[i..] } else { "" };
            continue;
        }
        return input;
    }
}

/// Strip leading comments/whitespace and trailing whitespace/semicolons.
fn strip_stmt(sql: &str) -> &str {
    skip_leading_comments_and_ws(sql)
        .trim()
        .trim_end_matches(';')
        .trim()
}

/// Parse a single-quoted SQL string literal from the start of `input`.
///
/// Handles doubled single quotes (`''`) and embedded newlines (e.g. PEM keys).
/// Returns `(decoded_string, remaining_slice)`.
pub(crate) fn parse_sql_string_literal(input: &str) -> Result<(String, &str), DdlError> {
    let s = skip_leading_comments_and_ws(input);
    let Some(after_open) = s.strip_prefix('\'') else {
        return Err(syntax_err("expected single-quoted string literal"));
    };
    let mut out = String::new();
    let mut chars = after_open.char_indices();
    while let Some((idx, ch)) = chars.next() {
        if ch == '\'' {
            if let Some((_, next_ch)) = chars.clone().next()
                && next_ch == '\''
            {
                out.push('\'');
                chars.next();
                continue;
            }
            return Ok((out, &after_open[idx + 1..]));
        }
        out.push(ch);
    }
    Err(syntax_err("unterminated single-quoted string literal"))
}

/// Consume a leading case-insensitive keyword followed by whitespace or end.
fn strip_keyword<'a>(input: &'a str, kw: &str) -> Option<&'a str> {
    let s = skip_leading_comments_and_ws(input);
    if s.len() < kw.len() {
        return None;
    }
    let (head, tail) = s.split_at(kw.len());
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    if tail.is_empty()
        || tail.starts_with("--")
        || tail.starts_with("/*")
        || tail
            .chars()
            .next()
            .is_some_and(|c| c.is_whitespace() || c == '(' || c == '=' || c == ')')
    {
        Some(tail)
    } else {
        None
    }
}

/// Parse an identifier token (alphanumeric, `_`, `-`).
fn parse_ident(input: &str) -> Result<(&str, &str), DdlError> {
    let s = skip_leading_comments_and_ws(input);
    let end = s
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '-'))
        .unwrap_or(s.len());
    if end == 0 {
        return Err(syntax_err("expected identifier"));
    }
    Ok((&s[..end], &s[end..]))
}

/// Parse `CREATE [OR REPLACE] PUSH PROVIDER <name> WITH (service_account_json = '...')`.
pub(crate) fn parse_create_push_provider(sql: &str) -> Result<CreatePushProviderCmd, DdlError> {
    let s = strip_stmt(sql);
    let rest = if let Some(r) = strip_keyword(s, "CREATE") {
        let r = if let Some(r2) = strip_keyword(r, "OR") {
            strip_keyword(r2, "REPLACE").ok_or_else(|| {
                syntax_err("syntax: CREATE [OR REPLACE] PUSH PROVIDER fcm WITH (service_account_json = '...')")
            })?
        } else {
            r
        };
        let r = strip_keyword(r, "PUSH").ok_or_else(|| {
            syntax_err(
                "syntax: CREATE [OR REPLACE] PUSH PROVIDER fcm WITH (service_account_json = '...')",
            )
        })?;
        strip_keyword(r, "PROVIDER").ok_or_else(|| {
            syntax_err(
                "syntax: CREATE [OR REPLACE] PUSH PROVIDER fcm WITH (service_account_json = '...')",
            )
        })?
    } else {
        return Err(syntax_err(
            "syntax: CREATE [OR REPLACE] PUSH PROVIDER fcm WITH (service_account_json = '...')",
        ));
    };

    let (provider, rest) = parse_ident(rest)?;
    let rest = strip_keyword(rest, "WITH")
        .ok_or_else(|| syntax_err("expected WITH (service_account_json = '...')"))?;
    let rest = rest
        .trim_start()
        .strip_prefix('(')
        .ok_or_else(|| syntax_err("expected '(' after WITH"))?;
    let (key, rest) = parse_ident(rest)?;
    if !key.eq_ignore_ascii_case("service_account_json") {
        return Err(syntax_err(format!(
            "unsupported push provider option '{key}'; expected service_account_json"
        )));
    }
    let rest = rest
        .trim_start()
        .strip_prefix('=')
        .ok_or_else(|| syntax_err("expected '=' after service_account_json"))?;
    let (service_account_json, rest) = parse_sql_string_literal(rest)?;
    let rest = rest
        .trim_start()
        .strip_prefix(')')
        .ok_or_else(|| syntax_err("expected ')' after service_account_json value"))?;
    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err(
            "unexpected trailing tokens in CREATE PUSH PROVIDER",
        ));
    }
    Ok(CreatePushProviderCmd {
        provider: provider.to_ascii_lowercase(),
        service_account_json,
    })
}

/// Parse `DROP PUSH PROVIDER <name>`.
pub(crate) fn parse_drop_push_provider(sql: &str) -> Result<String, DdlError> {
    let s = strip_stmt(sql);
    let rest = strip_keyword(s, "DROP")
        .and_then(|r| strip_keyword(r, "PUSH"))
        .and_then(|r| strip_keyword(r, "PROVIDER"))
        .ok_or_else(|| syntax_err("syntax: DROP PUSH PROVIDER fcm"))?;
    let (provider, rest) = parse_ident(rest)?;
    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err(
            "unexpected trailing tokens in DROP PUSH PROVIDER",
        ));
    }
    Ok(provider.to_ascii_lowercase())
}

fn parse_limit(rest: &str) -> Result<(usize, &str), DdlError> {
    let s = skip_leading_comments_and_ws(rest);
    let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    if end == 0 {
        return Err(syntax_err("expected positive integer after LIMIT"));
    }
    let val: usize = s[..end]
        .parse()
        .map_err(|_| syntax_err("invalid LIMIT value"))?;
    if val == 0 {
        return Err(syntax_err("LIMIT must be at least 1"));
    }
    Ok((val.min(MAX_PUSH_LIST_LIMIT), &s[end..]))
}

fn parse_limit_offset(mut rest: &str) -> Result<(usize, usize, &str), DdlError> {
    let mut limit = DEFAULT_PUSH_LIST_LIMIT;
    let mut offset = 0usize;
    if let Some(after_limit) = strip_keyword(rest, "LIMIT") {
        let (n, next) = parse_limit(after_limit)?;
        limit = n;
        rest = next;
    }
    if let Some(after_offset) = strip_keyword(rest, "OFFSET") {
        let s = skip_leading_comments_and_ws(after_offset);
        let end = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
        if end == 0 {
            return Err(syntax_err("expected non-negative integer after OFFSET"));
        }
        offset = s[..end]
            .parse()
            .map_err(|_| syntax_err("invalid OFFSET value"))?;
        rest = &s[end..];
    }
    Ok((limit, offset, rest))
}

/// Parse `SHOW PUSH DEVICES [WHERE user_id = '...'] [LIMIT N] [OFFSET M]`.
pub(crate) fn parse_show_push_devices(sql: &str) -> Result<ShowPushDevicesCmd, DdlError> {
    let s = strip_stmt(sql);
    let mut rest = strip_keyword(s, "SHOW")
        .and_then(|r| strip_keyword(r, "PUSH"))
        .and_then(|r| strip_keyword(r, "DEVICES"))
        .ok_or_else(|| {
            syntax_err("syntax: SHOW PUSH DEVICES [WHERE user_id = '...'] [LIMIT N] [OFFSET M]")
        })?;
    let mut user_id = None;
    if let Some(after_where) = strip_keyword(rest, "WHERE") {
        let after_col = strip_keyword(after_where, "USER_ID")
            .ok_or_else(|| syntax_err("SHOW PUSH DEVICES supports WHERE user_id = '...'"))?;
        let after_eq = after_col
            .trim_start()
            .strip_prefix('=')
            .ok_or_else(|| syntax_err("expected '=' after user_id"))?;
        let (val, next) = parse_sql_string_literal(after_eq)?;
        user_id = Some(val);
        rest = next;
    }
    let (limit, offset, rest) = parse_limit_offset(rest)?;
    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err(
            "unexpected trailing tokens in SHOW PUSH DEVICES",
        ));
    }
    Ok(ShowPushDevicesCmd {
        user_id,
        limit,
        offset,
    })
}

/// Parse `SHOW PUSH DELIVERIES [WHERE status = '...'] [LIMIT N] [OFFSET M]`.
pub(crate) fn parse_show_push_deliveries(sql: &str) -> Result<ShowPushDeliveriesCmd, DdlError> {
    let s = strip_stmt(sql);
    let mut rest = strip_keyword(s, "SHOW")
        .and_then(|r| strip_keyword(r, "PUSH"))
        .and_then(|r| strip_keyword(r, "DELIVERIES"))
        .ok_or_else(|| {
            syntax_err("syntax: SHOW PUSH DELIVERIES [WHERE status = '...'] [LIMIT N] [OFFSET M]")
        })?;
    let mut status = None;
    if let Some(after_where) = strip_keyword(rest, "WHERE") {
        let after_col = strip_keyword(after_where, "STATUS")
            .ok_or_else(|| syntax_err("SHOW PUSH DELIVERIES supports WHERE status = '...'"))?;
        let after_eq = after_col
            .trim_start()
            .strip_prefix('=')
            .ok_or_else(|| syntax_err("expected '=' after status"))?;
        let (val, next) = parse_sql_string_literal(after_eq)?;
        status = Some(val);
        rest = next;
    }
    let (limit, offset, rest) = parse_limit_offset(rest)?;
    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err(
            "unexpected trailing tokens in SHOW PUSH DELIVERIES",
        ));
    }
    Ok(ShowPushDeliveriesCmd {
        status,
        limit,
        offset,
    })
}

/// Parse `TEST PUSH TO (USER|TOKEN) '...' TITLE '...' BODY '...' [DATA '...']`.
pub(crate) fn parse_test_push(sql: &str) -> Result<TestPushCmd, DdlError> {
    let s = strip_stmt(sql);
    let rest = strip_keyword(s, "TEST")
        .and_then(|r| strip_keyword(r, "PUSH"))
        .and_then(|r| strip_keyword(r, "TO"))
        .ok_or_else(|| {
            syntax_err(
                "syntax: TEST PUSH TO (USER|TOKEN) '...' TITLE '...' BODY '...' [DATA '...']",
            )
        })?;

    let (target, rest) = if let Some(r) = strip_keyword(rest, "USER") {
        let (u, next) = parse_sql_string_literal(r)?;
        (TestPushTargetCmd::User(u), next)
    } else if let Some(r) = strip_keyword(rest, "TOKEN") {
        let (t, next) = parse_sql_string_literal(r)?;
        (TestPushTargetCmd::Token(t), next)
    } else {
        return Err(syntax_err("expected USER or TOKEN after TEST PUSH TO"));
    };

    let rest = strip_keyword(rest, "TITLE")
        .ok_or_else(|| syntax_err("expected TITLE '...' in TEST PUSH"))?;
    let (title, rest) = parse_sql_string_literal(rest)?;

    let rest = strip_keyword(rest, "BODY")
        .ok_or_else(|| syntax_err("expected BODY '...' in TEST PUSH"))?;
    let (body, mut rest) = parse_sql_string_literal(rest)?;

    let mut data_json = None;
    if let Some(r) = strip_keyword(rest, "DATA") {
        let (data, next) = parse_sql_string_literal(r)?;
        data_json = Some(data);
        rest = next;
    }

    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err("unexpected trailing tokens in TEST PUSH"));
    }

    Ok(TestPushCmd {
        target,
        title,
        body,
        data_json,
    })
}

/// Parse `REQUEUE PUSH DLQ [LIMIT N]`.
pub(crate) fn parse_requeue_push_dlq(sql: &str) -> Result<usize, DdlError> {
    let s = strip_stmt(sql);
    let mut rest = strip_keyword(s, "REQUEUE")
        .and_then(|r| strip_keyword(r, "PUSH"))
        .and_then(|r| strip_keyword(r, "DLQ"))
        .ok_or_else(|| syntax_err("syntax: REQUEUE PUSH DLQ [LIMIT N]"))?;
    let mut limit = DEFAULT_PUSH_LIST_LIMIT;
    if let Some(after_limit) = strip_keyword(rest, "LIMIT") {
        let (n, next) = parse_limit(after_limit)?;
        limit = n;
        rest = next;
    }
    if !skip_leading_comments_and_ws(rest).is_empty() {
        return Err(syntax_err("unexpected trailing tokens in REQUEUE PUSH DLQ"));
    }
    Ok(limit)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_create_push_provider_handles_multiline_and_escaped_quotes() {
        let sql = "CREATE OR REPLACE PUSH PROVIDER fcm WITH (service_account_json = '{\"note\":\"it''s ok\",\"private_key\":\"line1\nline2\"}');";
        let cmd = parse_create_push_provider(sql).expect("valid");
        assert_eq!(cmd.provider, "fcm");
        assert_eq!(
            cmd.service_account_json,
            "{\"note\":\"it's ok\",\"private_key\":\"line1\nline2\"}"
        );
    }

    #[test]
    fn parses_push_ddl_with_leading_and_inline_comments() {
        let create = "/* c1 /* nested */ */ CREATE /* c2 */ OR\nREPLACE PUSH PROVIDER fcm WITH (service_account_json = '{}');";
        assert_eq!(
            parse_create_push_provider(create).expect("create").provider,
            "fcm"
        );
        let drop_sql = "-- leading comment\nDROP\tPUSH  PROVIDER fcm;";
        assert_eq!(parse_drop_push_provider(drop_sql).expect("drop"), "fcm");
        let test_sql = "-- note\nTEST  PUSH\tTO  TOKEN 'tok' TITLE 'hi' BODY 'yo'";
        assert_eq!(
            parse_test_push(test_sql).expect("test").target,
            TestPushTargetCmd::Token("tok".to_string())
        );
    }

    #[test]
    fn parse_create_push_provider_rejects_bad_option() {
        let err = parse_create_push_provider("CREATE PUSH PROVIDER fcm WITH (foo = 'bar')")
            .expect_err("bad option");
        assert_eq!(err.sqlstate, "42601");
    }

    #[test]
    fn parse_drop_push_provider_valid() {
        assert_eq!(
            parse_drop_push_provider("DROP PUSH PROVIDER FCM;").expect("valid"),
            "fcm"
        );
    }

    #[test]
    fn parse_show_devices_and_deliveries() {
        let d = parse_show_push_devices("SHOW PUSH DEVICES WHERE user_id = 'alice' LIMIT 25")
            .expect("valid");
        assert_eq!(d.user_id.as_deref(), Some("alice"));
        assert_eq!(d.limit, 25);

        let dl =
            parse_show_push_deliveries("SHOW PUSH DELIVERIES WHERE status = 'sent' LIMIT 5000")
                .expect("valid");
        assert_eq!(dl.status.as_deref(), Some("sent"));
        assert_eq!(dl.limit, MAX_PUSH_LIST_LIMIT);
    }

    #[test]
    fn parse_test_push_user_and_token() {
        let u = parse_test_push(
            "TEST PUSH TO USER 'u1' TITLE 'Hello' BODY 'World' DATA '{\"k\":\"v\"}'",
        )
        .expect("valid");
        assert_eq!(u.target, TestPushTargetCmd::User("u1".into()));
        assert_eq!(u.title, "Hello");
        assert_eq!(u.body, "World");
        assert_eq!(u.data_json.as_deref(), Some("{\"k\":\"v\"}"));

        let t =
            parse_test_push("TEST PUSH TO TOKEN 'tok-123' TITLE 'Hi' BODY 'There'").expect("valid");
        assert_eq!(t.target, TestPushTargetCmd::Token("tok-123".into()));
        assert_eq!(t.data_json, None);
    }

    #[test]
    fn parse_requeue_dlq_default_and_limit() {
        assert_eq!(
            parse_requeue_push_dlq("REQUEUE PUSH DLQ").expect("valid"),
            DEFAULT_PUSH_LIST_LIMIT
        );
        assert_eq!(
            parse_requeue_push_dlq("REQUEUE PUSH DLQ LIMIT 42").expect("valid"),
            42
        );
    }
}
