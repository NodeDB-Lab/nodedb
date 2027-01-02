// SPDX-License-Identifier: BUSL-1.1

//! Session parameter methods (SET/SHOW) on SessionStore.

use super::connection::SessionId;
use nodedb_sql::parser::preprocess::lex::{
    SqlSegment, find_ascii_case_insensitive, segments, without_comments_checked,
};
use nodedb_types::strip_prefix_ascii_case_insensitive;

use super::store::SessionStore;

impl SessionStore {
    /// Set a session parameter.
    pub fn set_parameter(&self, addr: impl Into<SessionId>, key: String, value: String) {
        self.write_session(addr, |session| {
            if key.eq_ignore_ascii_case("default_transaction_read_only")
                && let Some(b) =
                    crate::control::server::shared::planning_overrides::parse_bool_session_value(
                        &value,
                    )
            {
                session.set_session_read_only_default(b);
            } else if key.eq_ignore_ascii_case("transaction_read_only")
                && let Some(b) =
                    crate::control::server::shared::planning_overrides::parse_bool_session_value(
                        &value,
                    )
            {
                if session.tx_state == super::state::TransactionState::InBlock {
                    session.set_current_txn_read_only(b);
                }
            } else {
                session.parameters.insert(key, value);
            }
        });
    }

    /// Reset one mutable session parameter to its connection default.
    pub fn reset_parameter(&self, addr: impl Into<SessionId>, key: &str) {
        let defaults = super::state::default_parameters();
        let default = defaults
            .into_iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(key));
        self.write_session(addr, |session| {
            if key.eq_ignore_ascii_case("default_transaction_read_only") {
                session.set_session_read_only_default(false);
                return;
            }
            if key.eq_ignore_ascii_case("transaction_read_only") {
                session.clear_txn_access_mode();
                return;
            }
            session
                .parameters
                .retain(|name, _| !name.eq_ignore_ascii_case(key));
            if let Some((name, value)) = default {
                session.parameters.insert(name, value);
            }
        });
    }

    /// Reset every mutable session parameter and tenant override.
    pub fn reset_all_parameters(&self, addr: impl Into<SessionId>) {
        self.write_session(addr, |session| {
            session.parameters = super::state::default_parameters();
            session.effective_tenant_id = None;
            session.set_session_read_only_default(false);
        });
    }

    /// Get a session parameter.
    pub fn get_parameter(&self, addr: impl Into<SessionId>, key: &str) -> Option<String> {
        self.read_session(addr, |session| {
            session.parameters.get(key).cloned().or_else(|| {
                session
                    .parameters
                    .iter()
                    .find(|(name, _)| name.eq_ignore_ascii_case(key))
                    .map(|(_, value)| value.clone())
            })
        })?
    }

    /// Get all session parameters.
    pub fn all_parameters(&self, addr: impl Into<SessionId>) -> Vec<(String, String)> {
        self.read_session(addr, |s| {
            let mut params: Vec<_> = s
                .parameters
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            params.sort_by(|a, b| a.0.cmp(&b.0));
            params
        })
        .unwrap_or_default()
    }
}

/// Parse a SET command: `SET [SESSION|LOCAL] key = value` or `SET key TO value`.
///
/// Supports plain single-quoted strings (`'it''s'`), escape strings (`E'a\nb'`),
/// dollar-quoted strings (`$$a=b$$`, `$tag$a$$b$tag$`), double-quoted values,
/// unquoted values, and a list of them (`a, 'b'`). A comment beside the value
/// is no part of it. Returns `(key, value)` on success, or `None` on an
/// unterminated block comment or another invalid syntax.
pub fn parse_set_command(sql: &str) -> Option<(String, String)> {
    let cleaned = without_comments_checked(sql).ok()?;
    let trimmed = cleaned.trim();

    // Strip SET prefix while retaining a suffix of the comment-blanked SQL text.
    let rest = strip_prefix_ascii_case_insensitive(trimmed, "SET SESSION ")
        .or_else(|| strip_prefix_ascii_case_insensitive(trimmed, "SET LOCAL "))
        .or_else(|| strip_prefix_ascii_case_insensitive(trimmed, "SET "))?;

    let rest = rest.trim();

    // Split on `=` only when it precedes any quote or ` TO ` separator, so
    // `SET key TO $$a=b$$` or `SET key TO 'a=b'` never splits inside the value.
    let eq_pos = rest.find('=').filter(|&pos| {
        let prefix = rest[..pos].trim();
        !prefix.is_empty()
            && !prefix.contains(['\'', '"', '$'])
            && find_ascii_case_insensitive(prefix, " TO ").is_none()
    });
    let (key, raw_value) = if let Some(eq_pos) = eq_pos {
        (rest[..eq_pos].trim(), rest[eq_pos + 1..].trim())
    } else {
        let to_pos = find_ascii_case_insensitive(rest, " TO ")?;
        (rest[..to_pos].trim(), rest[to_pos + 4..].trim())
    };

    if key.is_empty() {
        return None;
    }

    let key = key.to_lowercase();
    let value = decode_set_values(&key, raw_value)?;
    Some((key, value))
}

/// The text of the value or the value list on the right of `SET key =`, in
/// the form `SHOW` gives: the values with `, ` between them.
fn decode_set_values(key: &str, raw: &str) -> Option<String> {
    // A dollar-quoted string can hold a comma.
    if raw.starts_with('$') {
        return decode_set_value(raw);
    }
    let text = raw.trim().trim_end_matches(';').trim();
    let entries = list_entries(text);
    if let [only] = entries.as_slice() {
        return decode_set_value(only);
    }
    let values = entries.iter().map(|entry| {
        let entry = entry.trim();
        let value = decode_set_value(entry).filter(|value| !value.is_empty())?;
        // `search_path` lists names, so one that is no plain name is quoted.
        let quoted = entry.starts_with(['\'', '"', 'E', 'e']) && value != entry;
        Some(
            if key == "search_path" && quoted && !is_plain_name(&value) {
                format!("\"{}\"", value.replace('"', "\"\""))
            } else {
                value
            },
        )
    });
    Some(values.collect::<Option<Vec<_>>>()?.join(", "))
}

/// `text` cut at each comma that is outside a string and a quoted name.
fn list_entries(text: &str) -> Vec<String> {
    let mut entries = vec![String::new()];
    for segment in segments(text) {
        let (SqlSegment::Text(part)
        | SqlSegment::SingleQuotedString(part)
        | SqlSegment::QuotedIdent(part)) = segment
        else {
            continue;
        };
        let mut pieces = match segment {
            SqlSegment::Text(_) => part.split(',').collect::<Vec<_>>(),
            _ => vec![part],
        }
        .into_iter();
        if let (Some(last), Some(first)) = (entries.last_mut(), pieces.next()) {
            last.push_str(first);
        }
        entries.extend(pieces.map(str::to_owned));
    }
    entries
}

/// Whether `name` reads the same with and without double quotes.
fn is_plain_name(name: &str) -> bool {
    name.starts_with(|c: char| c == '_' || c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| matches!(c, '_' | '$') || c.is_ascii_lowercase() || c.is_ascii_digit())
}

/// Decode a `SET` RHS value literal: dollar-quoted (`$$...$$`, `$tag$...$tag$`),
/// escape string (`E'...'`), single-quoted (`'...'` with `''` escapes),
/// double-quoted (`"..."` with `""` escapes), or unquoted text.
fn decode_set_value(raw: &str) -> Option<String> {
    let raw = raw.trim().trim_end_matches(';').trim();
    if raw.is_empty() {
        return Some(String::new());
    }

    // Dollar-quoted string: `$$...$$` or `$tag$...$tag$`.
    if let Some(opened) = raw.strip_prefix('$') {
        let close = opened.find('$')? + 1;
        let tag = &raw[1..close];
        if !tag.is_empty()
            && (!tag
                .chars()
                .next()
                .is_some_and(|c| c == '_' || c.is_ascii_alphabetic())
                || !tag.chars().all(|c| c == '_' || c.is_ascii_alphanumeric()))
        {
            return None;
        }
        let delim = &raw[..=close];
        if raw.len() < delim.len() * 2 || !raw.ends_with(delim) {
            return None;
        }
        let inner = &raw[delim.len()..raw.len() - delim.len()];
        if inner.contains(delim) {
            return None;
        }
        return Some(inner.to_string());
    }

    // PostgreSQL escape string: `E'...'` / `e'...'`.
    if (raw.starts_with("E'") || raw.starts_with("e'")) && raw.len() >= 3 {
        let std::borrow::Cow::Owned(plain) = nodedb_types::escape_string::plain_escape_strings(raw)
        else {
            return None;
        };
        return decode_quoted_literal(&plain, '\'');
    }

    // Plain single-quoted string: `'...'` with `''` escape.
    if raw.starts_with('\'') {
        return decode_quoted_literal(raw, '\'');
    }

    // Double-quoted value: `"..."` with `""` escape.
    if raw.starts_with('"') {
        return decode_quoted_literal(raw, '"');
    }

    Some(raw.to_string())
}

/// Unquote a single- or double-quoted SQL literal, unescaping doubled quotes
/// and rejecting unterminated strings or stray unescaped interior quotes.
fn decode_quoted_literal(raw: &str, quote: char) -> Option<String> {
    let inner = raw.strip_prefix(quote)?.strip_suffix(quote)?;
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == quote {
            if chars.next() != Some(quote) {
                return None;
            }
            out.push(quote);
        } else {
            out.push(ch);
        }
    }
    Some(out)
}

/// Known PostgreSQL runtime parameters that `SHOW <name>` is allowed to
/// resolve through the session-parameter fallback.
///
/// Any `SHOW <name>` whose lowercased target is in this set, or that was
/// explicitly set via `SET <name> = ...` in the current session, is a
/// runtime-parameter request. Everything else is an administrative SHOW
/// command and must be routed through the DDL / AST router — the
/// session-parameter fallback returns `42704` (`undefined_object`) for
/// unrecognised names instead of silently emitting an empty single-row
/// response (the failure mode behind the `SHOW DATABASES` / `SHOW ROLES`
/// / `SHOW STATS` / `SHOW METRICS` / `SHOW MEMORY` ghost-row bug).
pub const KNOWN_PG_RUNTIME_PARAMETERS: &[&str] = &[
    "all",
    "application_name",
    "client_encoding",
    "client_min_messages",
    "cross_shard_txn",
    "datestyle",
    "default_read_consistency",
    "default_transaction_isolation",
    "default_transaction_read_only",
    "extra_float_digits",
    "integer_datetimes",
    "intervalstyle",
    "is_superuser",
    "lc_collate",
    "lc_ctype",
    "lc_messages",
    "lc_monetary",
    "lc_numeric",
    "lc_time",
    "server_encoding",
    "server_version",
    "server_version_num",
    "search_path",
    "session_authorization",
    "standard_conforming_strings",
    "statement_timeout",
    "timezone",
    "time zone",
    "transaction_isolation",
    "transaction_read_only",
    // NodeDB-specific session knobs settable via SET.
    "nodedb.consistency",
    "nodedb.tenant_id",
    "nodedb.force_shuffle_join",
    "nodedb.shuffle_num_parts",
    "nodedb.force_shuffle_agg",
    "nodedb.shuffle_agg_num_parts",
    "nodedb.broadcast_threshold_bytes",
    "nodedb.shuffle_agg_threshold",
    // Compares the columns a plan reads with the keys its input writes.
    "nodedb.row_key_probe",
    "rounding_mode",
];

/// Settable runtime parameters (case-insensitive). Subset of
/// [`KNOWN_PG_RUNTIME_PARAMETERS`] — excludes read-only server identity
/// parameters (`server_version`, `server_version_num`, `is_superuser`,
/// `integer_datetimes`, etc.) and includes NodeDB-specific knobs and the
/// identity / security keys handled by their own dispatch branches
/// (`tenant`, `role`, `session_authorization`). `SET <name>` for any name
/// outside this set returns `42704 undefined_object`, mirroring the
/// `SHOW <unknown>` rejection and closing the silent-store class.
pub const SETTABLE_RUNTIME_PARAMETERS: &[&str] = &[
    "application_name",
    "client_encoding",
    "client_min_messages",
    "datestyle",
    "default_transaction_isolation",
    "default_transaction_read_only",
    "extra_float_digits",
    "intervalstyle",
    "lc_collate",
    "lc_ctype",
    "lc_messages",
    "lc_monetary",
    "lc_numeric",
    "lc_time",
    "search_path",
    "standard_conforming_strings",
    "statement_timeout",
    "timezone",
    "time zone",
    "transaction_isolation",
    "transaction_read_only",
    "rounding_mode",
    // Identity / security keys — handled by their own dispatch branches
    // in `handle_set`; listed here so the allowlist accepts them as known
    // names before the dispatcher claims them.
    "tenant",
    "role",
    "session_authorization",
    // NodeDB-specific session knobs settable via SET.
    "nodedb.consistency",
    "default_read_consistency",
    "cross_shard_txn",
    "nodedb.tenant_id",
    "nodedb.auth_session",
    // Distributed shuffle-join override (permanent operator hint; the automatic
    // cost-model default is a separate effort). Read by the routing planner via
    // the session parameter bag.
    "nodedb.force_shuffle_join",
    "nodedb.shuffle_num_parts",
    // Distributed shuffle-aggregate override (FORCE path; cost-model auto-emit
    // is a separate effort). Read by the routing planner via the session
    // parameter bag.
    "nodedb.force_shuffle_agg",
    "nodedb.shuffle_agg_num_parts",
    // Auto-shuffle cost threshold (bytes). Operator/test override of the
    // node's `[tuning.cluster_transport] broadcast_threshold_bytes`. When both
    // join sides' analyzed sizes exceed this, the planner auto-selects shuffle.
    "nodedb.broadcast_threshold_bytes",
    // Auto-shuffle-aggregate cost threshold (distinct-group count). When a GROUP
    // BY's estimated group cardinality (from ANALYZE distinct_count) exceeds
    // this, the planner auto-selects a whole-aggregate shuffle.
    "nodedb.shuffle_agg_threshold",
    // Compares the columns a plan reads with the keys its input writes.
    "nodedb.row_key_probe",
    // Unprefixed NodeDB session knob — Calvin cross-shard mode (paired
    // SHOW cross_shard_txn). Read by the routing planner via the session
    // parameter bag.
    "cross_shard_txn",
];

/// Returns `true` if `name` (case-insensitive) is a runtime parameter that
/// can be set via `SET`. Used to reject unknown SET keys with `42704`,
/// matching the behavior of `SHOW <unknown>`.
pub fn is_known_settable_runtime_parameter(name: &str) -> bool {
    SETTABLE_RUNTIME_PARAMETERS
        .iter()
        .any(|p| p.eq_ignore_ascii_case(name))
}

/// Returns `true` if `name` (case-insensitive) is a known PostgreSQL or
/// NodeDB session parameter.
pub fn is_known_pg_runtime_parameter(name: &str) -> bool {
    KNOWN_PG_RUNTIME_PARAMETERS
        .iter()
        .any(|p| p.eq_ignore_ascii_case(name))
}

/// Parse a SHOW command: `SHOW <parameter>` or `SHOW ALL`.
///
/// Strips SQL comments outside literals/identifiers and returns the lowercased
/// parameter name (or `"all"` for `SHOW ALL`).
pub fn parse_show_command(sql: &str) -> Option<String> {
    let cleaned = without_comments_checked(sql).ok()?;
    let trimmed = cleaned.trim();
    let param = strip_prefix_ascii_case_insensitive(trimmed, "SHOW ")?
        .trim()
        .to_lowercase();
    if param.is_empty() {
        return None;
    }

    Some(param)
}

/// Parse a RESET command: `RESET <parameter>` or `RESET ALL`.
///
/// Strips SQL comments outside literals/identifiers and returns the lowercased
/// parameter name (or `"all"` for `RESET ALL`).
pub fn parse_reset_command(sql: &str) -> Option<String> {
    let cleaned = without_comments_checked(sql).ok()?;
    let trimmed = cleaned.trim();
    let param = strip_prefix_ascii_case_insensitive(trimmed, "RESET ")?
        .trim()
        .to_lowercase();
    if param.is_empty() {
        return None;
    }

    Some(param)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_parameters() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
        store.ensure_session(addr);

        assert_eq!(
            store.get_parameter(addr, "client_encoding"),
            Some("UTF8".into())
        );

        store.set_parameter(addr, "application_name".into(), "test_app".into());
        assert_eq!(
            store.get_parameter(addr, "application_name"),
            Some("test_app".into())
        );
    }

    #[test]
    fn reset_parameter_restores_canonical_defaults() {
        let store = SessionStore::new();
        let addr = "127.0.0.1:5000".parse().expect("socket address");
        store.ensure_session(addr);

        store.set_parameter(addr, "datestyle".into(), "SQL, DMY".into());
        store.reset_parameter(addr, "datestyle");
        assert_eq!(
            store.get_parameter(addr, "datestyle"),
            Some("ISO, MDY".into())
        );

        store.set_parameter(addr, "default_read_consistency".into(), "eventual".into());
        store.reset_parameter(addr, "default_read_consistency");
        assert_eq!(
            store.get_parameter(addr, "default_read_consistency"),
            Some("strong".into())
        );

        store.set_parameter(
            addr,
            "cross_shard_txn".into(),
            "best_effort_non_atomic".into(),
        );
        store.reset_parameter(addr, "cross_shard_txn");
        assert_eq!(
            store.get_parameter(addr, "cross_shard_txn"),
            Some("strict".into())
        );
    }

    #[test]
    fn reset_all_parameters_restores_defaults() {
        let store = SessionStore::new();
        let addr = "127.0.0.1:5000".parse().expect("socket address");
        store.ensure_session(addr);
        store.set_parameter(addr, "application_name".into(), "worker".into());
        store.set_parameter(addr, "nodedb.consistency".into(), "eventual".into());

        store.reset_all_parameters(addr);

        assert_eq!(
            store.get_parameter(addr, "application_name"),
            Some(String::new())
        );
        assert_eq!(
            store.get_parameter(addr, "nodedb.consistency"),
            Some("strong".into())
        );
    }

    #[test]
    fn parse_set_equals() {
        let (k, v) = parse_set_command("SET client_encoding = 'UTF8'").unwrap();
        assert_eq!(k, "client_encoding");
        assert_eq!(v, "UTF8");
    }

    #[test]
    fn parse_set_to() {
        let (k, v) = parse_set_command("SET search_path TO public").unwrap();
        assert_eq!(k, "search_path");
        assert_eq!(v, "public");
    }

    #[test]
    fn parse_set_to_after_unicode_key_preserves_original_offsets() {
        let (k, v) = parse_set_command("SET custom.ﬀﬀ TO enabled").unwrap();
        assert_eq!(k, "custom.ﬀﬀ");
        assert_eq!(v, "enabled");
    }

    #[test]
    fn parse_set_session() {
        let (k, v) = parse_set_command("SET SESSION nodedb.consistency = 'eventual'").unwrap();
        assert_eq!(k, "nodedb.consistency");
        assert_eq!(v, "eventual");
    }

    #[test]
    fn parse_set_nodedb_tenant() {
        let (k, v) = parse_set_command("SET nodedb.tenant_id = 5").unwrap();
        assert_eq!(k, "nodedb.tenant_id");
        assert_eq!(v, "5");
    }

    #[test]
    fn parse_set_escape_and_dollar_quoted_values() {
        let (k, v) = parse_set_command(r"SET application_name = E'a\nb\tc\'d'").unwrap();
        assert_eq!(k, "application_name");
        assert_eq!(v, "a\nb\tc'd");

        let (k, v) = parse_set_command(r"SET application_name = e'line1\nline2'").unwrap();
        assert_eq!(k, "application_name");
        assert_eq!(v, "line1\nline2");

        let (k, v) = parse_set_command("SET application_name = $$it's=ok$$").unwrap();
        assert_eq!(k, "application_name");
        assert_eq!(v, "it's=ok");

        let (k, v) = parse_set_command("SET application_name TO $tag$a=$$b$tag$").unwrap();
        assert_eq!(k, "application_name");
        assert_eq!(v, "a=$$b");

        let (k, v) = parse_set_command("SET application_name = 'it''s'").unwrap();
        assert_eq!(k, "application_name");
        assert_eq!(v, "it's");

        // Malformed escape or dollar-quoted values are refused.
        assert_eq!(parse_set_command(r"SET application_name = E'open"), None);
        assert_eq!(parse_set_command(r"SET application_name = E'\0'"), None);
        assert_eq!(parse_set_command("SET application_name = $$open"), None);
    }

    #[test]
    fn parse_set_value_lists() {
        for (sql, value) in [
            ("SET search_path = 'a', 'b'", "a, b"),
            ("SET search_path = a, \"B\"", "a, \"B\""),
            ("SET search_path TO \"$user\", public;", "\"$user\", public"),
            ("SET search_path = 'a, b'", "a, b"),
            ("SET datestyle = ISO, DMY", "ISO, DMY"),
            ("SET datestyle = 'ISO', 'DMY'", "ISO, DMY"),
        ] {
            let parsed = parse_set_command(sql).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!(parsed.1, value, "{sql}");
        }
        for sql in ["SET search_path = a,", "SET search_path = 'a', 'b"] {
            assert_eq!(parse_set_command(sql), None, "{sql}");
        }
    }

    #[test]
    fn parse_set_leaves_out_a_comment() {
        for sql in [
            "SET application_name = 'x' /* c */",
            "SET application_name = 'x' -- it's",
            "SET application_name = /* c */ 'x';",
            "SET application_name TO $$x$$ /* c */",
            "SET application_name = x /* 'c', d */",
        ] {
            let parsed = parse_set_command(sql).unwrap_or_else(|| panic!("{sql}"));
            assert_eq!(parsed.1, "x", "{sql}");
        }
        let (_, kept) = parse_set_command("SET application_name = 'a -- b, /* c */'").unwrap();
        assert_eq!(kept, "a -- b, /* c */");
        let (_, kept) = parse_set_command("SET application_name = $$a -- b, /* c$$ -- d").unwrap();
        assert_eq!(kept, "a -- b, /* c");
    }

    #[test]
    fn parse_show() {
        assert_eq!(
            parse_show_command("SHOW client_encoding"),
            Some("client_encoding".into())
        );
        assert_eq!(parse_show_command("SHOW ALL"), Some("all".into()));
        assert_eq!(parse_show_command("SHOW"), None);
    }

    #[test]
    fn parse_session_commands_strip_comments_and_keep_literals() {
        assert_eq!(
            parse_set_command("-- lead\nSET search_path /* mid */ = /* v */ 'public' -- tail"),
            Some(("search_path".into(), "public".into()))
        );
        assert_eq!(
            parse_set_command("SET/*c*/search_path/*c*/TO/*c*/public"),
            Some(("search_path".into(), "public".into()))
        );
        assert_eq!(
            parse_set_command("SET application_name = 'a /* b */ -- c' -- tail"),
            Some(("application_name".into(), "a /* b */ -- c".into()))
        );
        assert_eq!(
            parse_show_command("/* outer /* inner */ still */ SHOW search_path -- tail"),
            Some("search_path".into())
        );
        assert_eq!(
            parse_reset_command("/* c */ RESET /* mid */ search_path /* tail */"),
            Some("search_path".into())
        );
        assert_eq!(parse_show_command("/* unterminated SHOW search_path"), None);
        assert_eq!(parse_set_command("/* unterminated SET a = 1"), None);
        assert_eq!(parse_reset_command("/* unterminated RESET a"), None);
    }
}
