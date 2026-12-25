// SPDX-License-Identifier: Apache-2.0

//! The audit text of a statement: the text the metadata log and every audit
//! record carry. A statement that carries a secret records a redacted form.
//!
//! Secret-bearing statements:
//! - `CREATE CREDENTIAL`: every option but `TYPE`.
//! - `CREATE USER ... PASSWORD '<password>'`.
//! - `ALTER USER ... SET PASSWORD '<password>'`.
//!
//! A WASM function records its header without the module.
//!
//! A secret-bearing statement that does not parse keeps only its leading
//! keywords, so a malformed one never carries its secret either.

use super::{credential, user_auth};
use crate::ddl_ast::alter_ops::AlterUserOp;
use crate::ddl_ast::statement::{AuthStmt, NodedbStatement, TenantSelector};

const REDACTED: &str = "'<redacted>'";

/// The audit text of `sql`, or `None` when `sql` carries no secret and no
/// module and its own text is the audit text.
pub fn audit_text_for(sql: &str) -> Option<String> {
    let trimmed = sql.trim();
    let upper = trimmed.to_uppercase();
    if let Some(text) = credential::audit_text(trimmed, &upper) {
        return Some(text);
    }
    if let Some(text) = push_audit_text(trimmed) {
        return Some(text);
    }
    if upper.starts_with("CREATE ")
        && upper.contains("WASM")
        && let Some(text) = wasm_module_audit_text(trimmed)
    {
        return Some(text);
    }
    let create = upper.starts_with("CREATE USER ");
    if !create && !upper.starts_with("ALTER USER ") {
        return None;
    }
    let parsed = user_auth::try_parse(&upper, &[], trimmed)?;
    match parsed {
        Ok(NodedbStatement::Auth(AuthStmt::CreateUser {
            username,
            password,
            role,
            tenant,
            if_not_exists,
        })) => {
            let mut text = String::from("CREATE USER ");
            if if_not_exists {
                text.push_str("IF NOT EXISTS ");
            }
            text.push_str(&username);
            if !password.is_empty() {
                text.push_str(" WITH PASSWORD ");
                text.push_str(REDACTED);
            }
            if let Some(role) = role {
                text.push_str(" ROLE ");
                text.push_str(&role);
            }
            match tenant {
                Some(TenantSelector::Id(id)) => text.push_str(&format!(" TENANT {id}")),
                Some(TenantSelector::Name(name)) => text.push_str(&format!(" TENANT '{name}'")),
                None => {}
            }
            Some(text)
        }
        Ok(NodedbStatement::Auth(AuthStmt::AlterUser {
            username,
            op: AlterUserOp::SetPassword { .. },
        })) => Some(format!("ALTER USER {username} SET PASSWORD {REDACTED}")),
        // Every other form carries no secret.
        Ok(_) => None,
        Err(_) if create => Some("CREATE USER <redacted>".to_string()),
        Err(_) => Some("ALTER USER <redacted>".to_string()),
    }
}

/// The text of a `CREATE [AGGREGATE] FUNCTION ... LANGUAGE WASM AS '<base64>'`
/// up to its module. The catalog entry beside it carries the module and its
/// hash, so the text does not repeat megabytes of base64.
fn wasm_module_audit_text(trimmed: &str) -> Option<String> {
    use crate::parser::preprocess::lex::{SqlSegment, keyword_position_outside_literals, segments};

    // The header ends at the first AS. A SQL function has its body there, so
    // LANGUAGE WASM inside a body never matches.
    let header_end = keyword_position_outside_literals(trimmed, "AS")?;
    let header = trimmed.get(..header_end)?;
    let header_segments = segments(header);
    let words: Vec<&str> = header_segments
        .iter()
        .filter_map(|segment| match segment {
            SqlSegment::Text(text) => Some(*text),
            _ => None,
        })
        .flat_map(str::split_whitespace)
        .collect();
    let creates = words
        .iter()
        .take(5)
        .any(|word| word.eq_ignore_ascii_case("FUNCTION"));
    let is_wasm = words.windows(2).any(|pair| {
        pair[0].eq_ignore_ascii_case("LANGUAGE") && pair[1].eq_ignore_ascii_case("WASM")
    });
    (creates && is_wasm).then(|| format!("{header}AS '<module>'"))
}

fn is_safe_provider_name(tok: &str) -> bool {
    !tok.is_empty()
        && !tok.eq_ignore_ascii_case("WITH")
        && tok
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn push_audit_text(trimmed: &str) -> Option<String> {
    use crate::parser::preprocess::lex::{SqlSegment, segments};

    let segs = segments(trimmed);
    let mut words: Vec<(&str, bool)> = Vec::with_capacity(7);
    for (seg_idx, seg) in segs.iter().enumerate() {
        match seg {
            SqlSegment::LineComment(_) | SqlSegment::BlockComment(_) => continue,
            SqlSegment::SingleQuotedString(_) => {
                words.push(("", false));
                if words.len() == 7 {
                    break;
                }
            }
            SqlSegment::QuotedIdent(q) => {
                words.push((q, false));
                if words.len() == 7 {
                    break;
                }
            }
            SqlSegment::Text(text) => {
                let ends_with_ws = text.bytes().last().is_some_and(|b| b.is_ascii_whitespace());
                let mut iter = text.split_ascii_whitespace().peekable();
                while let Some(raw) = iter.next() {
                    let is_last = iter.peek().is_none();
                    let next_is_opaque = is_last
                        && !ends_with_ws
                        && matches!(
                            segs.get(seg_idx + 1),
                            Some(SqlSegment::SingleQuotedString(_) | SqlSegment::QuotedIdent(_))
                        );
                    words.push((raw, !next_is_opaque));
                    if words.len() == 7 {
                        break;
                    }
                }
                if words.len() == 7 {
                    break;
                }
            }
        }
    }

    let eq = |idx: usize, kw: &str| {
        words
            .get(idx)
            .is_some_and(|(w, _)| w.eq_ignore_ascii_case(kw))
    };
    let name_at = |idx: usize| {
        words
            .get(idx)
            .filter(|(w, clean)| *clean && is_safe_provider_name(w))
            .map(|(w, _)| *w)
    };

    if eq(0, "CREATE") && eq(1, "OR") && eq(2, "REPLACE") && eq(3, "PUSH") && eq(4, "PROVIDER") {
        return Some(match name_at(5) {
            Some(n) => format!("CREATE OR REPLACE PUSH PROVIDER {n} /* redacted */"),
            None => "CREATE OR REPLACE PUSH PROVIDER /* redacted */".to_string(),
        });
    }
    if eq(0, "CREATE") && eq(1, "PUSH") && eq(2, "PROVIDER") {
        return Some(match name_at(3) {
            Some(n) => format!("CREATE PUSH PROVIDER {n} /* redacted */"),
            None => "CREATE PUSH PROVIDER /* redacted */".to_string(),
        });
    }
    if eq(0, "TEST") && eq(1, "PUSH") && eq(2, "TO") && eq(3, "TOKEN") {
        return Some("TEST PUSH TO TOKEN /* redacted */".to_string());
    }
    let push_table_at = |start: usize| -> Option<String> {
        let mut parts: Vec<String> = Vec::with_capacity(4);
        let mut expect_dot = false;
        for (w, _) in words.iter().skip(start) {
            if w.is_empty() {
                break;
            }
            if w.eq_ignore_ascii_case("VALUES")
                || w.eq_ignore_ascii_case("SET")
                || w.eq_ignore_ascii_case("SELECT")
            {
                break;
            }
            let head = w.split('(').next().unwrap_or("");
            let has_paren = head.len() < w.len();
            if head == "." {
                expect_dot = false;
                continue;
            }
            if expect_dot && !head.starts_with('.') {
                break;
            }
            if !head.is_empty() {
                for seg in head.split('.') {
                    if !seg.is_empty() {
                        parts.push(seg.to_string());
                    }
                }
            }
            expect_dot = !head.ends_with('.');
            if has_paren {
                break;
            }
        }
        let table = parts.last()?;
        let unquoted = table
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .unwrap_or(table);
        (unquoted.eq_ignore_ascii_case("_push_outbox")
            || unquoted.eq_ignore_ascii_case("_push_devices"))
        .then(|| parts.join("."))
    };
    if eq(0, "INSERT")
        && eq(1, "INTO")
        && let Some(target) = push_table_at(2)
    {
        return Some(format!("INSERT INTO {target} /* redacted */"));
    }
    if eq(0, "UPSERT")
        && eq(1, "INTO")
        && let Some(target) = push_table_at(2)
    {
        return Some(format!("UPSERT INTO {target} /* redacted */"));
    }
    if eq(0, "UPDATE")
        && let Some(target) = push_table_at(1)
    {
        return Some(format!("UPDATE {target} /* redacted */"));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::audit_text_for;

    #[test]
    fn a_wasm_function_records_its_header_without_the_module() {
        assert_eq!(
            audit_text_for(
                "CREATE OR REPLACE AGGREGATE FUNCTION f(x INT) RETURNS INT language wasm \
                 WITH (FUEL = 5) AS 'AGFzbQ=='"
            )
            .as_deref(),
            Some(
                "CREATE OR REPLACE AGGREGATE FUNCTION f(x INT) RETURNS INT language wasm \
                 WITH (FUEL = 5) AS '<module>'"
            )
        );
        for sql in [
            "CREATE FUNCTION f(x INT) RETURNS TEXT AS 'LANGUAGE WASM AS'",
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE SQL AS $$ x + 1 $$",
            "SELECT 'CREATE FUNCTION LANGUAGE WASM' AS x",
            "CREATE FUNCTION f(x INT) RETURNS INT /* LANGUAGE WASM */ AS $$ x + 1 $$",
        ] {
            assert_eq!(audit_text_for(sql), None, "{sql}");
        }
    }

    #[test]
    fn push_provider_and_test_token_are_redacted() {
        let sql = "CREATE OR REPLACE PUSH PROVIDER fcm WITH (service_account_json = '{\"private_key\":\"-----BEGIN PRIVATE KEY-----\\nSECRET\"}')";
        assert_eq!(
            audit_text_for(sql).as_deref(),
            Some("CREATE OR REPLACE PUSH PROVIDER fcm /* redacted */")
        );
        assert_eq!(
            audit_text_for("create push provider fcm with (service_account_json = 'secret')")
                .as_deref(),
            Some("CREATE PUSH PROVIDER fcm /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE OR REPLACE PUSH PROVIDER").as_deref(),
            Some("CREATE OR REPLACE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE PUSH PROVIDER").as_deref(),
            Some("CREATE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE PUSH PROVIDER WITH (service_account_json = 'secret')")
                .as_deref(),
            Some("CREATE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("TEST PUSH TO TOKEN 'fcm-tok-secret-123' TITLE 'hi' BODY 'there'")
                .as_deref(),
            Some("TEST PUSH TO TOKEN /* redacted */")
        );
        assert_eq!(
            audit_text_for("test push to token").as_deref(),
            Some("TEST PUSH TO TOKEN /* redacted */")
        );
        assert_eq!(
            audit_text_for("TEST PUSH TO USER 'u1' TITLE 'hi' BODY 'there'"),
            None
        );
        assert_eq!(
            audit_text_for("INSERT INTO _push_outbox (token) VALUES ('secret')").as_deref(),
            Some("INSERT INTO _push_outbox /* redacted */")
        );
        assert_eq!(
            audit_text_for("INSERT INTO \"_push_outbox\" (token) VALUES ('secret')").as_deref(),
            Some("INSERT INTO \"_push_outbox\" /* redacted */")
        );
        assert_eq!(
            audit_text_for("UPSERT INTO db._push_outbox (token) VALUES ('secret')").as_deref(),
            Some("UPSERT INTO db._push_outbox /* redacted */")
        );
        assert_eq!(
            audit_text_for("UPDATE db.\"_push_devices\" SET fcm_token = 'secret'").as_deref(),
            Some("UPDATE db.\"_push_devices\" /* redacted */")
        );
        assert_eq!(
            audit_text_for("UPDATE _push_devices SET fcm_token = 'secret'").as_deref(),
            Some("UPDATE _push_devices /* redacted */")
        );
        assert_eq!(
            audit_text_for("INSERT INTO _push_outbox(token) VALUES ('secret')").as_deref(),
            Some("INSERT INTO _push_outbox /* redacted */")
        );
        assert_eq!(
            audit_text_for("INSERT INTO \"db\".\"_push_outbox\" (token) VALUES ('secret')")
                .as_deref(),
            Some("INSERT INTO \"db\".\"_push_outbox\" /* redacted */")
        );
        assert_eq!(
            audit_text_for("INSERT INTO db . _push_outbox (token) VALUES ('secret')").as_deref(),
            Some("INSERT INTO db._push_outbox /* redacted */")
        );
        assert_eq!(
            audit_text_for("INSERT INTO db._push_outbox(token) VALUES ('secret')").as_deref(),
            Some("INSERT INTO db._push_outbox /* redacted */")
        );
        assert_eq!(
            audit_text_for("UPDATE \"db\".\"_push_devices\" SET fcm_token = 'secret'").as_deref(),
            Some("UPDATE \"db\".\"_push_devices\" /* redacted */")
        );
        assert_eq!(
            audit_text_for("/* c */ CREATE  OR\nREPLACE PUSH PROVIDER fcm WITH (service_account_json = 'secret')")
                .as_deref(),
            Some("CREATE OR REPLACE PUSH PROVIDER fcm /* redacted */")
        );
        assert_eq!(
            audit_text_for("-- c\nTEST  PUSH\tTO  TOKEN 'fcm-tok-secret-123' TITLE 'hi'")
                .as_deref(),
            Some("TEST PUSH TO TOKEN /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE /* x */ PUSH /* y */ PROVIDER 'secret-json'").as_deref(),
            Some("CREATE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE PUSH PROVIDER fcm'secret-tok' WITH ()").as_deref(),
            Some("CREATE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE OR REPLACE PUSH PROVIDER {\"private_key\":\"SECRET\"}")
                .as_deref(),
            Some("CREATE OR REPLACE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE PUSH PROVIDER sk=supersecret WITH ()").as_deref(),
            Some("CREATE PUSH PROVIDER /* redacted */")
        );
        assert_eq!(
            audit_text_for("CREATE PUSH PROVIDER my-fcm_1 WITH (service_account_json = 's')")
                .as_deref(),
            Some("CREATE PUSH PROVIDER my-fcm_1 /* redacted */")
        );
    }

    #[test]
    fn a_credential_keeps_its_name_and_type_only() {
        assert_eq!(
            audit_text_for(" create credential earthdata (TYPE 'bearer', TOKEN 'tok-secret') ")
                .as_deref(),
            Some("CREATE CREDENTIAL earthdata (TYPE 'bearer', <redacted>)")
        );
        let s3 = audit_text_for(
            "CREATE CREDENTIAL l (TYPE 's3', ACCESS_KEY_ID 'tok-a', SECRET_ACCESS_KEY 'tok-b', \
             REGION 'r', SESSION_TOKEN 'tok-c')",
        );
        assert_eq!(
            s3.as_deref(),
            Some("CREATE CREDENTIAL l (TYPE 's3', <redacted>)")
        );
        assert_eq!(
            audit_text_for("CREATE CREDENTIAL x (TYPE 'bearer', TOKEN 'tok-secret', 'tok-2')")
                .as_deref(),
            Some("CREATE CREDENTIAL <redacted>")
        );
    }

    #[test]
    fn a_user_password_is_removed() {
        assert_eq!(
            audit_text_for("CREATE USER alice WITH PASSWORD 'pw-secret' ROLE readwrite TENANT 7")
                .as_deref(),
            Some("CREATE USER alice WITH PASSWORD '<redacted>' ROLE readwrite TENANT 7")
        );
        assert_eq!(
            audit_text_for("create user if not exists bob password 'pw-secret' tenant 'acme'")
                .as_deref(),
            Some("CREATE USER IF NOT EXISTS bob WITH PASSWORD '<redacted>' TENANT 'acme'")
        );
        assert_eq!(
            audit_text_for("ALTER USER alice SET PASSWORD 'pw-secret'").as_deref(),
            Some("ALTER USER alice SET PASSWORD '<redacted>'")
        );
        // A malformed statement keeps only its leading keywords.
        assert_eq!(
            audit_text_for("CREATE USER bob WITH PASSWORD 'pw-secret' BOGUS").as_deref(),
            Some("CREATE USER <redacted>")
        );
        assert_eq!(
            audit_text_for("ALTER USER bob SET PASSWORD 'pw-secret' extra").as_deref(),
            Some("ALTER USER <redacted>")
        );
    }

    #[test]
    fn a_statement_without_a_secret_keeps_its_text() {
        for sql in [
            "ALTER USER alice SET ROLE readonly",
            "ALTER USER alice PASSWORD NEVER EXPIRES",
            "DROP CREDENTIAL earthdata",
            "DROP USER alice",
            "CREATE COLLECTION tok",
        ] {
            assert_eq!(audit_text_for(sql), None, "{sql}");
        }
    }
}
