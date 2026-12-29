// SPDX-License-Identifier: Apache-2.0

//! Extract and strip NodeDB-specific bitemporal clauses before sqlparser
//! sees the statement.
//!
//! Supported forms (case-insensitive, whitespace-tolerant):
//!
//! ```sql
//! -- Table scan style (existing):
//! SELECT ... FROM t FOR SYSTEM_TIME AS OF 1700000000000 WHERE ...
//! SELECT ... FROM t FOR VALID_TIME CONTAINS 1700000000000 WHERE ...
//! SELECT ... FROM t FOR VALID_TIME FROM 1700000000000 TO 1700001000000 WHERE ...
//!
//! -- Array read style (CockroachDB-inspired, two orthogonal clauses):
//! SELECT ... FROM array_slice(...) AS OF SYSTEM TIME 1700000000000
//! SELECT ... FROM array_slice(...) AS OF VALID TIME 1700000000000
//! SELECT ... FROM array_slice(...) AS OF SYSTEM TIME 1700000000000 AS OF VALID TIME 1700000001000
//! ```
//!
//! A function-form escape hatch is also accepted, anywhere in the statement,
//! for pgwire drivers that reject non-standard clauses:
//!
//! ```sql
//! SELECT __system_as_of__(1700000000000) FROM t WHERE ...
//! ```
//!
//! All recognised clauses are extracted once per statement. Repeated clauses
//! of the same kind return `Err`; conflicting valid-time forms (CONTAINS +
//! FROM/TO) return `Err`.
//!
//! Timestamps are **milliseconds since Unix epoch**. Accepted expression forms:
//! - Integer literal (milliseconds since epoch)
//! - `NOW()` — resolved to the current wall-clock millisecond
//! - ISO-8601 / RFC-3339 timestamp string `'2024-01-15T00:00:00Z'`
//!
//! Any other expression form is rejected with a typed `TemporalParseError`
//! naming the unsupported form.

use super::lex::{find_ascii_case_insensitive_from, keyword_position_outside_literals};
use super::system_as_of_call::strip_system_as_of_function;
use crate::temporal::{TemporalScope, ValidTime};
use nodedb_types::SystemTimeScope;

/// Output of the temporal preprocess stage.
#[derive(Debug)]
pub struct Extracted {
    /// SQL with every temporal clause stripped, safe to hand to sqlparser.
    pub sql: String,
    /// Extracted temporal qualifier. Default when no clause was present.
    pub temporal: TemporalScope,
}

/// Error shape — surfaced as `SqlError::Parse` by the caller.
#[derive(Debug)]
pub struct TemporalParseError(pub String);

/// Strip temporal clauses from `sql` and return the rewritten text plus the
/// extracted `TemporalScope`. Returns `Ok(None)` when no temporal clause is
/// present so the caller can short-circuit to the existing pipeline.
pub fn extract(sql: &str) -> Result<Option<Extracted>, TemporalParseError> {
    extract_bounded(sql, ExprBoundary::SqlClause)
}

/// Where an unquoted `AS OF` expression ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExprBoundary {
    /// At the next SQL clause keyword (`WHERE`, `LIMIT`, `ORDER`, ...).
    SqlClause,
    /// At the next whitespace. The graph DSL and MATCH use it: their clause
    /// keywords (`DEPTH`, `LABEL`, `RETURN`, ...) are not SQL keywords.
    Token,
}

/// [`extract`] with the `AS OF` expression ending at `boundary`.
pub fn extract_bounded(
    sql: &str,
    boundary: ExprBoundary,
) -> Result<Option<Extracted>, TemporalParseError> {
    let mut scope = TemporalScope::default();
    let mut working = sql.to_string();
    let mut any = false;

    // FOR SYSTEM_TIME AS OF (table-scan style)
    if let Some((rewritten, ms)) = strip_system_time_as_of(&working)? {
        working = rewritten;
        scope.system_time = SystemTimeScope::AsOf(ms);
        any = true;
    }
    // __system_as_of__(<int>) function escape hatch
    if let Some((rewritten, ms)) = strip_system_as_of_function(&working)? {
        if scope.system_time.is_temporal() {
            return Err(TemporalParseError(
                "multiple FOR SYSTEM_TIME / __system_as_of__ clauses".into(),
            ));
        }
        working = rewritten;
        scope.system_time = SystemTimeScope::AsOf(ms);
        any = true;
        if strip_system_as_of_function(&working)?.is_some() {
            return Err(TemporalParseError(
                "multiple __system_as_of__ clauses in one statement".into(),
            ));
        }
    }
    // AS OF SYSTEM TIME <expr> (array read style, CockroachDB-inspired)
    if let Some((rewritten, sys_scope)) = strip_as_of_system_time(&working, boundary)? {
        if scope.system_time.is_temporal() {
            return Err(TemporalParseError(
                "multiple system-time AS OF clauses in one statement".into(),
            ));
        }
        working = rewritten;
        scope.system_time = sys_scope;
        any = true;
        if strip_as_of_system_time(&working, boundary)?.is_some() {
            return Err(TemporalParseError(
                "multiple system-time AS OF clauses in one statement".into(),
            ));
        }
    }
    // FOR VALID_TIME CONTAINS/FROM…TO (table-scan style)
    if let Some((rewritten, vt)) = strip_valid_time(&working)? {
        working = rewritten;
        scope.valid_time = vt;
        any = true;
        if strip_valid_time(&working)?.is_some() {
            return Err(TemporalParseError(
                "multiple FOR VALID_TIME clauses in one statement".into(),
            ));
        }
    }
    // AS OF VALID TIME <expr> (array read style)
    if let Some((rewritten, ms)) = strip_as_of_valid_time(&working, boundary)? {
        if !matches!(scope.valid_time, ValidTime::Any) {
            return Err(TemporalParseError(
                "multiple valid-time AS OF clauses in one statement".into(),
            ));
        }
        working = rewritten;
        scope.valid_time = ValidTime::At(ms);
        any = true;
        if strip_as_of_valid_time(&working, boundary)?.is_some() {
            return Err(TemporalParseError(
                "multiple valid-time AS OF clauses in one statement".into(),
            ));
        }
    }

    if any {
        Ok(Some(Extracted {
            sql: working,
            temporal: scope,
        }))
    } else {
        Ok(None)
    }
}

/// Return `(sql[offset..].trim_start(), byte_offset_after_leading_ws)`.
fn trim_start_at(sql: &str, offset: usize) -> (&str, usize) {
    let rest = sql.get(offset..).unwrap_or_default();
    let trimmed = rest.trim_start();
    (trimmed, offset + (rest.len() - trimmed.len()))
}

/// Splice out `sql[start..end]`, substituting `replacement` and optionally
/// normalizing surrounding whitespace when stripping standalone `AS OF` clauses.
pub(super) fn replace_span(
    sql: &str,
    start: usize,
    end: usize,
    replacement: &str,
    trim_edges: bool,
) -> String {
    let before = sql.get(..start).unwrap_or_default();
    let after = sql.get(end..).unwrap_or_default();
    let (before, after) = if trim_edges {
        (before.trim_end(), after.trim_start())
    } else {
        (before, after)
    };
    let mut out = String::with_capacity(before.len() + replacement.len() + after.len());
    out.push_str(before);
    out.push_str(replacement);
    out.push_str(after);
    if trim_edges {
        out.trim().to_string()
    } else {
        out
    }
}

/// Match `FOR SYSTEM_TIME AS OF <integer>` case-insensitively and strip it.
fn strip_system_time_as_of(sql: &str) -> Result<Option<(String, i64)>, TemporalParseError> {
    let Some(start) = keyword_position_outside_literals(sql, "FOR SYSTEM_TIME") else {
        return Ok(None);
    };
    let (trimmed, kw_start) = trim_start_at(sql, start + "FOR SYSTEM_TIME".len());
    if !nodedb_types::starts_with_ascii_case_insensitive(trimmed, "AS OF") {
        return Err(TemporalParseError(
            "FOR SYSTEM_TIME must be followed by AS OF <ms>".into(),
        ));
    }
    let (ms, end_abs) = parse_trailing_i64(sql, kw_start + "AS OF".len())?;
    Ok(Some((replace_span(sql, start, end_abs, " ", false), ms)))
}

/// Match `FOR VALID_TIME CONTAINS <int>` or
/// `FOR VALID_TIME FROM <int> TO <int>` and strip whichever is present.
fn strip_valid_time(sql: &str) -> Result<Option<(String, ValidTime)>, TemporalParseError> {
    let Some(start) = keyword_position_outside_literals(sql, "FOR VALID_TIME") else {
        return Ok(None);
    };
    let (trimmed, kw_start) = trim_start_at(sql, start + "FOR VALID_TIME".len());

    if nodedb_types::starts_with_ascii_case_insensitive(trimmed, "CONTAINS") {
        let (ms, end_abs) = parse_trailing_i64(sql, kw_start + "CONTAINS".len())?;
        return Ok(Some((
            replace_span(sql, start, end_abs, " ", false),
            ValidTime::At(ms),
        )));
    }
    if nodedb_types::starts_with_ascii_case_insensitive(trimmed, "FROM") {
        let (lo, lo_end) = parse_trailing_i64(sql, kw_start + "FROM".len())?;
        let (after_lo_trimmed, to_start) = trim_start_at(sql, lo_end);
        if !nodedb_types::starts_with_ascii_case_insensitive(after_lo_trimmed, "TO") {
            return Err(TemporalParseError(
                "FOR VALID_TIME FROM <ms> must be followed by TO <ms>".into(),
            ));
        }
        let (hi, hi_end) = parse_trailing_i64(sql, to_start + "TO".len())?;
        if hi <= lo {
            return Err(TemporalParseError(format!(
                "FOR VALID_TIME FROM {lo} TO {hi}: hi must be > lo"
            )));
        }
        return Ok(Some((
            replace_span(sql, start, hi_end, " ", false),
            ValidTime::Range(lo, hi),
        )));
    }
    Err(TemporalParseError(
        "FOR VALID_TIME must be followed by CONTAINS or FROM".into(),
    ))
}

/// Resolve a temporal expression token to milliseconds since Unix epoch.
///
/// Supported forms:
/// - Integer literal — interpreted directly as milliseconds.
/// - `NOW()` — resolved to the current wall-clock millisecond via
///   `nodedb_types::checked_wall_now_ms`, which reads the JS clock on wasm32.
///   This is evaluated once at parse time, not
///   deferred, so the resolved value is stable for the duration of the query.
/// - ISO-8601 / RFC-3339 string literal `'2024-01-15T00:00:00Z'` — parsed
///   with [`chrono`]'s `DateTime::parse_from_rfc3339`.
///
/// Any other expression form is rejected with a descriptive error rather than
/// silently defaulting, so callers always get exactly the version they asked for.
pub(crate) fn parse_temporal_expr(token: &str) -> Result<i64, TemporalParseError> {
    let t = token.trim();

    // Integer literal
    if let Ok(v) = t.parse::<i64>() {
        return Ok(v);
    }

    // NOW() — case-insensitive
    if t.eq_ignore_ascii_case("NOW()") {
        return nodedb_types::checked_wall_now_ms().ok_or_else(|| {
            TemporalParseError(
                "AS OF NOW(): the system clock reads before the Unix epoch; \
                 correct the NTP or RTC config, or pass an explicit time"
                    .into(),
            )
        });
    }

    // ISO-8601 string literal: 'YYYY-MM-DDTHH:MM:SSZ' (with surrounding quotes)
    if let Some(inner) = t
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .or_else(|| t.strip_prefix('"').and_then(|s| s.strip_suffix('"')))
    {
        // Try RFC-3339 first (most common).
        if let Ok(dt) = inner.parse::<chrono::DateTime<chrono::Utc>>() {
            return Ok(dt.timestamp_millis());
        }
        // Also try NaiveDateTime + assume UTC.
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(inner, "%Y-%m-%dT%H:%M:%S") {
            use chrono::TimeZone as _;
            return Ok(chrono::Utc.from_utc_datetime(&ndt).timestamp_millis());
        }
        return Err(TemporalParseError(format!(
            "AS OF temporal expression: cannot parse timestamp string '{inner}'; \
             expected RFC-3339 / ISO-8601 (e.g. '2024-01-15T00:00:00Z')"
        )));
    }

    Err(TemporalParseError(format!(
        "AS OF temporal expression '{t}' is not supported; \
         use an integer (ms since epoch), NOW(), or an ISO-8601 string literal \
         (e.g. '2024-01-15T00:00:00Z')"
    )))
}

/// Match `AS OF SYSTEM TIME <expr>` (case-insensitive) anywhere in `sql` and
/// strip it. The expression may be an integer literal, `NOW()`, or an ISO-8601
/// timestamp string. Returns `None` if the clause is absent.
///
/// This is the CockroachDB-inspired form used on array read queries. It is
/// parsed by NodeDB's pre-processor (option b — string-based extraction before
/// sqlparser-rs sees the statement) because sqlparser-rs does not natively
/// support the `AS OF VALID TIME` variant that the array engine also needs.
/// Using the same pre-processor approach for both keeps the two clauses
/// consistent and avoids mixing native sqlparser AS-OF support with custom
/// preprocessing in the same pipeline.
fn strip_as_of_system_time(
    sql: &str,
    boundary: ExprBoundary,
) -> Result<Option<(String, SystemTimeScope)>, TemporalParseError> {
    let keyword = "AS OF SYSTEM TIME";
    let Some(start) = keyword_position_outside_literals(sql, keyword) else {
        return Ok(None);
    };
    let after_kw = start + keyword.len();
    let (scope, end_abs) = parse_as_of_expr(sql, after_kw, boundary)?;
    Ok(Some((replace_span(sql, start, end_abs, " ", true), scope)))
}

/// Match `AS OF VALID TIME <expr>` (case-insensitive) anywhere in `sql` and
/// strip it. Same expression forms as `strip_as_of_system_time`. Returns `None`
/// if the clause is absent.
fn strip_as_of_valid_time(
    sql: &str,
    boundary: ExprBoundary,
) -> Result<Option<(String, i64)>, TemporalParseError> {
    let keyword = "AS OF VALID TIME";
    let Some(start) = keyword_position_outside_literals(sql, keyword) else {
        return Ok(None);
    };
    let after_kw = start + keyword.len();
    let (scope, end_abs) = parse_as_of_expr(sql, after_kw, boundary)?;
    let ms = match scope {
        SystemTimeScope::AsOf(ms) => ms,
        SystemTimeScope::AllVersions => {
            return Err(TemporalParseError(
                "AS OF VALID TIME NULL is not supported; NULL (all-versions) \
                 applies only to SYSTEM TIME"
                    .into(),
            ));
        }
        SystemTimeScope::Current => {
            return Err(TemporalParseError(
                "AS OF VALID TIME requires an expression".into(),
            ));
        }
        SystemTimeScope::Pinned { .. } | SystemTimeScope::TxnSnapshot { .. } => {
            return Err(TemporalParseError(
                "AS OF VALID TIME takes a time, not a pinned system-time ordinal".into(),
            ));
        }
    };
    Ok(Some((replace_span(sql, start, end_abs, " ", true), ms)))
}

/// Extract the temporal expression that follows an AS-OF keyword at `offset`
/// in `sql`. Returns `(resolved_ms, end_offset_exclusive)`.
///
/// The expression is delimited by end-of-string or the next keyword-boundary
/// token (a subsequent `AS OF`, or certain SQL keywords that cannot appear
/// inside a temporal expression). Quoted string literals are consumed whole.
fn parse_as_of_expr(
    sql: &str,
    offset: usize,
    boundary: ExprBoundary,
) -> Result<(SystemTimeScope, usize), TemporalParseError> {
    let (trimmed, abs_start) = trim_start_at(sql, offset);

    // If the next non-whitespace character opens a quoted string, consume
    // through the closing quote.
    if let Some(quote) = trimmed.chars().next().filter(|c| matches!(c, '\'' | '"')) {
        let inner_start = quote.len_utf8();
        let close = trimmed
            .get(inner_start..)
            .and_then(|s| s.find(quote))
            .ok_or_else(|| {
                TemporalParseError(format!(
                    "AS OF temporal expression: unterminated string literal at offset {abs_start}"
                ))
            })?;
        let end_rel = inner_start + close + quote.len_utf8(); // include closing quote
        let token = trimmed.get(..end_rel).ok_or_else(|| {
            TemporalParseError(format!(
                "AS OF temporal expression: invalid quoted slice at offset {abs_start}"
            ))
        })?;
        return Ok((
            SystemTimeScope::AsOf(parse_temporal_expr(token)?),
            abs_start + end_rel,
        ));
    }

    const STOP_TOKENS: &[&str] = &[
        "AS OF",
        "WHERE",
        "LIMIT",
        "ORDER",
        "GROUP",
        "HAVING",
        "UNION",
        "EXCEPT",
        "INTERSECT",
        "FETCH",
        "OFFSET",
        "JOIN",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "NATURAL",
        "ON",
        "USING",
        ";",
    ];
    let mut end_rel = match boundary {
        ExprBoundary::SqlClause => trimmed.len(),
        ExprBoundary::Token => trimmed
            .find(|c: char| c.is_ascii_whitespace())
            .unwrap_or(trimmed.len()),
    };
    // Stop at unmatched `)`, `,`, or `;` at parenthesis depth 0 so `NOW()`
    // keeps its own matched parentheses while `9999999999999)` and `NOW())`
    // end the temporal expression cleanly.
    let mut depth: usize = 0;
    for (idx, ch) in trimmed.char_indices() {
        if idx >= end_rel {
            break;
        }
        match ch {
            '(' => depth += 1,
            ')' if depth > 0 => depth -= 1,
            ')' | ',' | ';' if depth == 0 => {
                end_rel = end_rel.min(idx);
                break;
            }
            _ => {}
        }
    }
    for stop in STOP_TOKENS {
        // Match only at leading and trailing word boundaries so keywords do
        // not split inside identifiers.
        let mut search_from = 0;
        while let Some(abs_pos) = find_ascii_case_insensitive_from(trimmed, stop, search_from) {
            if abs_pos >= end_rel {
                break;
            }
            let at_start = abs_pos == 0
                || trimmed
                    .get(..abs_pos)
                    .is_some_and(|p| p.ends_with(|c: char| c.is_ascii_whitespace()));
            let stop_end = abs_pos + stop.len();
            let at_end = *stop == ";"
                || stop_end == trimmed.len()
                || trimmed.get(stop_end..).is_some_and(|s| {
                    s.starts_with(|c: char| c.is_ascii_whitespace() || matches!(c, ')' | ',' | ';'))
                });
            if at_start && at_end {
                end_rel = end_rel.min(abs_pos);
                break;
            }
            search_from = stop_end;
        }
    }
    let token = trimmed.get(..end_rel).map(str::trim).unwrap_or_default();
    if token.is_empty() {
        return Err(TemporalParseError(format!(
            "AS OF clause at offset {abs_start} has no expression"
        )));
    }
    let raw_end = abs_start + end_rel;
    if token.eq_ignore_ascii_case("NULL") {
        return Ok((SystemTimeScope::AllVersions, raw_end));
    }
    Ok((SystemTimeScope::AsOf(parse_temporal_expr(token)?), raw_end))
}

/// Parse an optionally-signed integer starting at `offset` in `sql`, skipping
/// leading whitespace. Returns `(value, end_offset_exclusive)`.
fn parse_trailing_i64(sql: &str, offset: usize) -> Result<(i64, usize), TemporalParseError> {
    let (trimmed, abs_start) = trim_start_at(sql, offset);
    let end_rel = trimmed
        .char_indices()
        .take_while(|(i, c)| c.is_ascii_digit() || (*i == 0 && *c == '-'))
        .map(|(i, c)| i + c.len_utf8())
        .last()
        .ok_or_else(|| TemporalParseError(format!("expected integer at offset {offset}")))?;
    let num_str = trimmed
        .get(..end_rel)
        .ok_or_else(|| TemporalParseError(format!("expected integer at offset {offset}")))?;
    if trimmed
        .get(end_rel..)
        .and_then(|s| s.chars().next())
        .is_some_and(|c| !c.is_ascii_whitespace() && !matches!(c, ';' | ',' | ')'))
    {
        return Err(TemporalParseError(format!(
            "invalid character after integer temporal expression at offset {}",
            abs_start + end_rel
        )));
    }
    let v: i64 = num_str
        .parse()
        .map_err(|_| TemporalParseError(format!("not an i64: {num_str}")))?;
    Ok((v, abs_start + end_rel))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One statement holds one valid-time qualifier, read by every relation.
    /// A second clause, on a LATERAL inner side say, is refused.
    #[test]
    fn a_second_valid_time_clause_is_refused() {
        for sql in [
            "SELECT * FROM a FOR VALID_TIME CONTAINS 1 JOIN LATERAL \
             (SELECT * FROM b FOR VALID_TIME CONTAINS 2 WHERE b.k = a.k) x ON true",
            "SELECT * FROM a AS OF VALID TIME 1 JOIN LATERAL \
             (SELECT * FROM b AS OF VALID TIME 2 WHERE b.k = a.k) x ON true",
            "SELECT * FROM a FOR VALID_TIME CONTAINS 1 JOIN LATERAL \
             (SELECT * FROM b AS OF VALID TIME 2 WHERE b.k = a.k) x ON true",
        ] {
            assert!(extract(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn passthrough_no_temporal() {
        assert!(extract("SELECT * FROM t WHERE x = 1").unwrap().is_none());
    }

    #[test]
    fn unicode_in_invalid_as_of_expression_returns_error_without_panicking() {
        let result = extract("SELECT * FROM t FOR SYSTEM_TIME AS OF 100ﬀﬀ LIMIT 1");
        assert!(result.is_err());
    }

    #[test]
    fn system_time_as_of() {
        let ex = extract("SELECT * FROM t FOR SYSTEM_TIME AS OF 100 WHERE x = 1")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(100));
        assert_eq!(ex.temporal.valid_time, ValidTime::Any);
        assert!(!ex.sql.to_uppercase().contains("FOR SYSTEM_TIME"));
        assert!(ex.sql.contains("WHERE x = 1"));
    }

    #[test]
    fn valid_time_contains() {
        let ex = extract("SELECT * FROM t FOR VALID_TIME CONTAINS 250")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.valid_time, ValidTime::At(250));
        assert!(!ex.sql.to_uppercase().contains("FOR VALID_TIME"));
    }

    #[test]
    fn valid_time_range() {
        let ex = extract("SELECT * FROM t FOR VALID_TIME FROM 100 TO 300 LIMIT 10")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.valid_time, ValidTime::Range(100, 300));
        assert!(ex.sql.contains("LIMIT 10"));
    }

    #[test]
    fn combined_system_and_valid() {
        let ex = extract(
            "SELECT * FROM t FOR SYSTEM_TIME AS OF 500 FOR VALID_TIME CONTAINS 250 LIMIT 5",
        )
        .unwrap()
        .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(500));
        assert_eq!(ex.temporal.valid_time, ValidTime::At(250));
    }

    #[test]
    fn function_form() {
        let ex = extract("SELECT __system_as_of__(777), x FROM t")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(777));
        assert!(ex.sql.contains("TRUE"));
        assert!(!ex.sql.contains("__system_as_of__"));
    }

    #[test]
    fn invalid_range_rejects() {
        assert!(extract("SELECT * FROM t FOR VALID_TIME FROM 500 TO 100").is_err());
    }

    #[test]
    fn valid_time_missing_verb() {
        assert!(extract("SELECT * FROM t FOR VALID_TIME 100").is_err());
    }

    #[test]
    fn as_of_system_time_integer() {
        let ex = extract("SELECT * FROM array_slice('g', '{}') AS OF SYSTEM TIME 1700000000000")
            .unwrap()
            .unwrap();
        assert_eq!(
            ex.temporal.system_time,
            SystemTimeScope::AsOf(1_700_000_000_000)
        );
        assert!(!ex.sql.to_uppercase().contains("AS OF SYSTEM TIME"));
    }

    #[test]
    fn as_of_valid_time_integer() {
        let ex = extract("SELECT * FROM array_slice('g', '{}') AS OF VALID TIME 1700000000001")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.valid_time, ValidTime::At(1_700_000_000_001));
        assert!(!ex.sql.to_uppercase().contains("AS OF VALID TIME"));
    }

    #[test]
    fn as_of_system_time_iso8601() {
        let ex = extract(
            "SELECT * FROM array_slice('g', '{}') AS OF SYSTEM TIME '2024-01-15T00:00:00Z'",
        )
        .unwrap()
        .unwrap();
        // 2024-01-15T00:00:00Z in ms
        assert_eq!(
            ex.temporal.system_time,
            SystemTimeScope::AsOf(1_705_276_800_000)
        );
        assert!(!ex.sql.to_uppercase().contains("AS OF SYSTEM TIME"));
    }

    #[test]
    fn as_of_both_clauses() {
        let ex = extract(
            "SELECT * FROM array_slice('g', '{}') AS OF SYSTEM TIME 500 AS OF VALID TIME 250",
        )
        .unwrap()
        .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(500));
        assert_eq!(ex.temporal.valid_time, ValidTime::At(250));
    }

    #[test]
    fn as_of_system_time_now() {
        let before = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let ex = extract("SELECT * FROM array_slice('g', '{}') AS OF SYSTEM TIME NOW()")
            .unwrap()
            .unwrap();
        let after = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let SystemTimeScope::AsOf(ts) = ex.temporal.system_time else {
            panic!("NOW() resolves to AsOf, got {:?}", ex.temporal.system_time);
        };
        assert!(
            ts >= before && ts <= after,
            "NOW() ts {ts} not in [{before}, {after}]"
        );
    }

    #[test]
    fn as_of_system_time_unsupported_expr_rejected() {
        let err = extract(
            "SELECT * FROM array_slice('g', '{}') AS OF SYSTEM TIME NOW() - INTERVAL '1 day'",
        );
        assert!(err.is_err(), "INTERVAL expression should be rejected");
    }

    #[test]
    fn as_of_duplicate_system_time_rejected() {
        assert!(
            extract("SELECT * FROM t AS OF SYSTEM TIME 100 AS OF SYSTEM TIME 200").is_err(),
            "duplicate AS OF SYSTEM TIME should be rejected"
        );
    }

    #[test]
    fn system_time_in_string_literal_not_triggered() {
        // `FOR SYSTEM_TIME` inside a string literal must NOT be detected as a
        // temporal clause.
        let result = extract("SELECT * FROM t WHERE name = 'FOR SYSTEM_TIME'").unwrap();
        assert!(
            result.is_none(),
            "FOR SYSTEM_TIME inside string literal must not trigger, got: {result:?}"
        );
    }

    #[test]
    fn system_time_as_of_outside_literal_triggered() {
        let ex = extract("SELECT * FROM t FOR SYSTEM_TIME AS OF 100")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(100));
    }

    #[test]
    fn as_of_system_time_null_is_all_versions() {
        let ex = extract("SELECT * FROM t AS OF SYSTEM TIME NULL WHERE x = 1")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AllVersions);
        assert!(!ex.sql.to_uppercase().contains("AS OF SYSTEM TIME"));
        assert!(ex.sql.contains("WHERE x = 1"));
    }

    #[test]
    fn as_of_system_time_null_case_insensitive() {
        let ex = extract("SELECT * FROM t AS OF SYSTEM TIME null")
            .unwrap()
            .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AllVersions);
    }

    #[test]
    fn as_of_valid_time_null_rejected() {
        assert!(
            extract("SELECT * FROM t AS OF VALID TIME NULL").is_err(),
            "AS OF VALID TIME NULL must be rejected"
        );
    }

    #[test]
    fn token_boundary_ends_the_expression_at_whitespace() {
        let ex = extract_bounded(
            "GRAPH TRAVERSE IN 'g' FROM 'a' AS OF SYSTEM TIME 1700 DEPTH 2 \
             AS OF VALID TIME '2024-01-15T00:00:00Z' LABEL 'l'",
            ExprBoundary::Token,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AsOf(1700));
        assert_eq!(ex.temporal.valid_time, ValidTime::At(1_705_276_800_000));
        assert_eq!(ex.sql, "GRAPH TRAVERSE IN 'g' FROM 'a' DEPTH 2 LABEL 'l'");
    }

    #[test]
    fn token_boundary_reads_null_and_now() {
        let ex = extract_bounded(
            "MATCH (a)-[:l]->(b) AS OF SYSTEM TIME NULL RETURN a",
            ExprBoundary::Token,
        )
        .unwrap()
        .unwrap();
        assert_eq!(ex.temporal.system_time, SystemTimeScope::AllVersions);
        assert_eq!(ex.sql, "MATCH (a)-[:l]->(b) RETURN a");
        let ex = extract_bounded(
            "MATCH (a)-[:l]->(b) AS OF SYSTEM TIME NOW() RETURN a",
            ExprBoundary::Token,
        )
        .unwrap()
        .unwrap();
        assert!(matches!(ex.temporal.system_time, SystemTimeScope::AsOf(_)));
    }

    /// A quoted expression parses with either quote. A lone quote is a typed
    /// error, never a panic.
    #[test]
    fn a_quoted_as_of_expression_parses_or_errors() {
        for sql in [
            "SELECT * FROM t AS OF SYSTEM TIME '2024-01-15T00:00:00Z'",
            "SELECT * FROM t AS OF SYSTEM TIME \"2024-01-15T00:00:00Z\"",
        ] {
            let ex = extract(sql).unwrap().unwrap();
            assert_eq!(
                ex.temporal.system_time,
                SystemTimeScope::AsOf(1_705_276_800_000),
                "{sql}"
            );
        }
        for sql in [
            "SELECT * FROM t AS OF SYSTEM TIME '",
            "SELECT * FROM t AS OF SYSTEM TIME \"",
        ] {
            assert!(extract(sql).is_err(), "{sql}");
        }
    }

    #[test]
    fn lone_quote_in_temporal_expr_returns_error_not_panic() {
        for token in ["'", "\"", "''", "\"\"", "'bad'", "  '  "] {
            assert!(parse_temporal_expr(token).is_err(), "{token}");
        }
    }

    #[test]
    fn unicode_long_s_before_temporal_subkeywords_does_not_shift_offsets() {
        // U+017F ('ſ') uppercases to 'S' (2 UTF-8 bytes -> 1 byte), so
        // uppercasing a tail containing it shifts byte offsets relative to `sql`.
        for sql in [
            "SELECT * FROM t FOR SYSTEM_TIME \u{017f} AS OF 100",
            "SELECT * FROM t FOR VALID_TIME \u{017f} CONTAINS 100",
            "SELECT * FROM t FOR VALID_TIME FROM 100 \u{017f} TO 200",
            "SELECT * FROM t FOR SYSTEM_TIME AS OF 100 /* \u{017f} */",
            "SELECT * FROM t FOR VALID_TIME CONTAINS 100 /* \u{017f} */",
            "SELECT * FROM t FOR VALID_TIME FROM 100 TO 200 /* \u{017f} */",
        ] {
            let _ = extract(sql);
        }
    }
}

#[cfg(test)]
mod system_as_of_tests {
    use super::super::system_as_of_call::strip_system_as_of_function;
    use super::extract;

    #[test]
    fn literals_comments_and_longer_names_are_left_alone() {
        for sql in [
            "SELECT '__system_as_of__(100)'",
            "SELECT \"__system_as_of__(100)\" FROM t",
            "SELECT 1 -- __system_as_of__(100)",
            "SELECT 1 /* __system_as_of__(100) */",
            "SELECT foo__system_as_of__(100)",
        ] {
            assert!(strip_system_as_of_function(sql).unwrap().is_none(), "{sql}");
        }
        let (_, ms) = strip_system_as_of_function("SELECT __system_as_of__(100)")
            .unwrap()
            .unwrap();
        assert_eq!(ms, 100);
    }

    #[test]
    fn a_call_after_a_bare_name_is_found() {
        let (rewritten, ms) =
            strip_system_as_of_function("SELECT __system_as_of__ AS a, __system_as_of__(100)")
                .unwrap()
                .unwrap();
        assert_eq!(ms, 100);
        assert_eq!(rewritten, "SELECT __system_as_of__ AS a, TRUE");
    }

    #[test]
    fn two_calls_in_one_statement_are_refused() {
        let err = extract("SELECT __system_as_of__(1), __system_as_of__(2) FROM t").unwrap_err();
        assert_eq!(err.0, "multiple __system_as_of__ clauses in one statement");
    }

    #[test]
    fn as_of_stops_before_closing_paren_comma_and_join() {
        for (sql, expected_scope) in [
            (
                "SELECT count(*) FROM (SELECT id FROM h AS OF SYSTEM TIME 9999999999999) AS m",
                nodedb_types::SystemTimeScope::AsOf(9999999999999),
            ),
            (
                "WITH q AS (SELECT id FROM h AS OF SYSTEM TIME 9999999999999) SELECT count(*) FROM q",
                nodedb_types::SystemTimeScope::AsOf(9999999999999),
            ),
            (
                "SELECT id FROM h WHERE id IN (SELECT id FROM h AS OF SYSTEM TIME 9999999999999)",
                nodedb_types::SystemTimeScope::AsOf(9999999999999),
            ),
            (
                "SELECT a.id FROM h a AS OF SYSTEM TIME 9999999999999 JOIN h b ON b.id = a.id",
                nodedb_types::SystemTimeScope::AsOf(9999999999999),
            ),
        ] {
            let extracted = extract(sql)
                .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
                .unwrap_or_else(|| panic!("{sql}: expected temporal extraction"));
            assert_eq!(extracted.temporal.system_time, expected_scope, "{sql}");
            assert!(
                !extracted.sql.contains("9999999999999"),
                "{sql} -> {}",
                extracted.sql
            );
        }

        let now = extract("SELECT count(*) FROM (SELECT id FROM h AS OF SYSTEM TIME NOW()) AS m")
            .expect("NOW() before )")
            .expect("expected temporal extraction");
        assert!(matches!(
            now.temporal.system_time,
            nodedb_types::SystemTimeScope::AsOf(_)
        ));
        assert!(now.sql.contains(") AS m"), "{}", now.sql);

        let valid =
            extract("SELECT count(*) FROM (SELECT id FROM h AS OF VALID TIME 9999999999999) AS m")
                .expect("VALID TIME before )")
                .expect("expected temporal extraction");
        assert_eq!(
            valid.temporal.valid_time,
            crate::temporal::ValidTime::At(9999999999999)
        );
        assert!(valid.sql.contains(") AS m"), "{}", valid.sql);

        let comma = extract("SELECT count(*) FROM h AS OF SYSTEM TIME 9999999999999, other")
            .expect("comma after AS OF")
            .expect("expected temporal extraction");
        assert_eq!(
            comma.temporal.system_time,
            nodedb_types::SystemTimeScope::AsOf(9999999999999)
        );
        assert!(comma.sql.contains(", other"), "{}", comma.sql);
    }
}
