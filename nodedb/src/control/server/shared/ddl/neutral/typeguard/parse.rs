// SPDX-License-Identifier: BUSL-1.1

//! Parsing helpers for TYPEGUARD DDL field definitions.
//!
//! Parse errors are the protocol-neutral [`DdlError`].

use nodedb_sql::parser::preprocess::lex::{
    find_ascii_case_insensitive, find_ascii_case_insensitive_from,
};
use nodedb_sql::parser::type_expr::parse_type_expr;
use nodedb_types::TypeGuardFieldDef;

use super::super::super::result::DdlError;
use super::super::super::sql_parse::resolve_name_token;
use super::injected_expr::validate_injected_expr;

/// Extract collection name from `... TYPEGUARD [IF EXISTS] ON <collection> ...`.
pub(super) fn extract_collection_name(sql: &str) -> Result<String, DdlError> {
    let on_pos = find_ascii_case_insensitive(sql, " ON ")
        .ok_or_else(|| err("42601", "TYPEGUARD requires ON <collection>"))?;
    let after_on = sql[on_pos + 4..].trim_start();
    // Collection name ends at whitespace or '('
    let end = after_on
        .find(|c: char| c.is_whitespace() || c == '(')
        .unwrap_or(after_on.len());
    let name = resolve_name_token(after_on[..end].trim());
    if name.is_empty() {
        return Err(err("42601", "missing collection name after ON"));
    }
    Ok(name)
}

/// `s` with the content of every quoted literal and identifier replaced by
/// `_`, byte for byte, so a position found in the result names the same
/// position in `s`. A doubled quote closes and reopens, which masks the same.
fn mask_quoted(s: &str) -> Result<String, DdlError> {
    let mut quote = None;
    let mut out = Vec::with_capacity(s.len());
    for byte in s.bytes() {
        match quote {
            Some(open) if byte == open => {
                quote = None;
                out.push(byte);
            }
            Some(_) => out.push(b'_'),
            None => {
                if byte == b'\'' || byte == b'"' {
                    quote = Some(byte);
                }
                out.push(byte);
            }
        }
    }
    if quote.is_some() {
        return Err(err("42601", "unterminated quote in TYPEGUARD definition"));
    }
    String::from_utf8(out).map_err(|_| err("42601", "TYPEGUARD definition is not UTF-8"))
}

/// Extract the content between the outermost `(` and matching `)` in `sql`.
pub(super) fn extract_outer_parens(sql: &str) -> Result<String, DdlError> {
    let masked = mask_quoted(sql)?;
    let start = masked
        .find('(')
        .ok_or_else(|| err("42601", "TYPEGUARD requires ( ... ) field list"))?;
    let body = &masked[start + 1..];
    let mut depth = 1usize;
    let mut end = 0;
    for (i, ch) in body.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    end = i;
                    break;
                }
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Err(err(
            "42601",
            "unmatched parentheses in TYPEGUARD field list",
        ));
    }
    Ok(sql[start + 1..start + 1 + end].trim().to_string())
}

/// Parse a comma-separated list of field definitions.
///
/// Each definition: `field_name type_expr [REQUIRED] [CHECK (expr)]`
pub(super) fn parse_field_list(list: &str) -> Result<Vec<TypeGuardFieldDef>, DdlError> {
    let mut guards = Vec::new();
    // Split on commas that are not inside parentheses.
    let mut depth = 0i32;
    let mut start = 0;
    let mut segments: Vec<&str> = Vec::new();
    for (i, ch) in mask_quoted(list)?.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            ',' if depth == 0 => {
                segments.push(&list[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    segments.push(&list[start..]);

    for seg in segments {
        let seg = seg.trim();
        if seg.is_empty() {
            continue;
        }
        guards.push(parse_single_field(seg)?);
    }
    Ok(guards)
}

/// Parse one field definition: `field_name type_expr [REQUIRED] [CHECK (expr)]`.
pub(super) fn parse_single_field(s: &str) -> Result<TypeGuardFieldDef, DdlError> {
    let s = s.trim();
    if s.is_empty() {
        return Err(err("42601", "empty field definition"));
    }

    // Field name: first token (may contain dots for nested paths).
    let mut tokens = s.splitn(2, |c: char| c.is_whitespace());
    let field = resolve_name_token(
        tokens
            .next()
            .ok_or_else(|| err("42601", "missing field name"))?,
    );
    let rest = tokens.next().unwrap_or("").trim();

    if rest.is_empty() {
        return Err(err(
            "42601",
            &format!("field '{field}': missing type expression"),
        ));
    }

    // Keywords and parentheses are read from the masked text, values from `rest`.
    let masked = mask_quoted(rest)?;

    // Detect REQUIRED keyword (must be standalone token, not part of type expr).
    let required = masked
        .split_whitespace()
        .any(|token| token.eq_ignore_ascii_case("REQUIRED"));

    // Extract CHECK expression if present.
    // Find CHECK in the original-case `rest` to preserve case in the expression,
    // using case-insensitive search to avoid byte-offset mismatch with `upper_rest`.
    let check_expr = if let Some(check_pos) = find_word_boundary(&masked, "CHECK") {
        let after_check = &masked[check_pos + 5..];
        let paren_start = after_check
            .find('(')
            .ok_or_else(|| err("42601", &format!("field '{field}': CHECK requires (expr)")))?;
        let body = &after_check[paren_start + 1..];
        let mut depth = 1usize;
        let mut end = 0;
        for (i, ch) in body.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        end = i;
                        break;
                    }
                }
                _ => {}
            }
        }
        if depth != 0 {
            return Err(err(
                "42601",
                &format!("field '{field}': unmatched parentheses in CHECK"),
            ));
        }
        let body_at = check_pos + 5 + paren_start + 1;
        Some(rest[body_at..body_at + end].trim().to_string())
    } else {
        None
    };

    // The type expression is everything before REQUIRED, CHECK, DEFAULT, VALUE.
    let type_end = {
        let mut end = rest.len();
        for kw in &["REQUIRED", "CHECK", "DEFAULT", "VALUE"] {
            if let Some(pos) = find_word_boundary(&masked, kw) {
                end = end.min(pos);
            }
        }
        end
    };

    let type_expr = rest[..type_end].trim().to_uppercase();

    if type_expr.is_empty() {
        return Err(err(
            "42601",
            &format!("field '{field}': missing type expression"),
        ));
    }

    // The declaration must name a type the engine resolves. `parse_type_expr`
    // is the parser that enforces the guard on every write, so a spelling it
    // rejects fails here instead of failing each later write.
    parse_type_expr(&type_expr).map_err(|e| err("42601", &format!("field '{field}': {e}")))?;

    // The write path enforces the CHECK with this parser, so a CHECK it cannot
    // parse fails here instead of failing each later write.
    if let Some(expr) = check_expr.as_deref() {
        nodedb_query::expr_parse::parse_generated_expr(expr).map_err(|e| {
            err(
                "42601",
                &format!("field '{field}': CHECK expression '{expr}' is invalid: {e}"),
            )
        })?;
    }

    // Extract DEFAULT expression if present.
    let default_expr = if let Some(def_pos) = find_word_boundary(&masked, "DEFAULT") {
        let after = &rest[def_pos + 7..];
        let from = rest.len() - after.trim_start().len();
        // The value extends to the next keyword or the end.
        let default_end = from + find_next_keyword(&masked[from..]);
        Some(rest[from..default_end].trim().to_string())
    } else {
        None
    };

    // Extract VALUE expression if present.
    let value_expr = if let Some(val_pos) = find_word_boundary(&masked, "VALUE") {
        let after = &rest[val_pos + 5..];
        let from = rest.len() - after.trim_start().len();
        // The value extends to the next keyword or the end.
        let value_end = from + find_next_keyword(&masked[from..]);
        Some(rest[from..value_end].trim().to_string())
    } else {
        None
    };

    // DEFAULT and VALUE are mutually exclusive.
    if default_expr.is_some() && value_expr.is_some() {
        return Err(err(
            "42601",
            &format!("field '{field}': DEFAULT and VALUE are mutually exclusive"),
        ));
    }

    // Both clauses produce a field value on every write, so a declaration the
    // write path cannot evaluate is refused here.
    if let Some(expr) = default_expr.as_deref() {
        validate_injected_expr(&field, "DEFAULT", expr)?;
    }
    if let Some(expr) = value_expr.as_deref() {
        validate_injected_expr(&field, "VALUE", expr)?;
    }

    Ok(TypeGuardFieldDef {
        field,
        type_expr,
        required,
        check_expr,
        default_expr,
        value_expr,
    })
}

/// Find the byte position of `word` as a standalone token (preceded by whitespace or start).
fn find_word_boundary(haystack: &str, word: &str) -> Option<usize> {
    let mut start = 0;
    while let Some(abs_pos) = find_ascii_case_insensitive_from(haystack, word, start) {
        let before_ok = abs_pos == 0
            || haystack
                .as_bytes()
                .get(abs_pos - 1)
                .is_some_and(|&b| b == b' ' || b == b'\t');
        let after_ok = abs_pos + word.len() >= haystack.len()
            || haystack
                .as_bytes()
                .get(abs_pos + word.len())
                .is_some_and(|&b| b == b' ' || b == b'\t' || b == b'(');
        if before_ok && after_ok {
            return Some(abs_pos);
        }
        start = abs_pos + word.len();
    }
    None
}

/// Find the end of a DEFAULT/VALUE expression — stops at the next keyword
/// (REQUIRED, CHECK, DEFAULT, VALUE) or end of string.
fn find_next_keyword(s: &str) -> usize {
    let mut end = s.len();
    for kw in &["REQUIRED", "CHECK", "DEFAULT", "VALUE"] {
        if let Some(pos) = find_word_boundary(s, kw) {
            end = end.min(pos);
        }
    }
    end
}

/// Build a protocol-neutral [`DdlError`] with the given SQLSTATE + message.
pub(super) fn err(code: &str, msg: &str) -> DdlError {
    DdlError::new(code, msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collection_after_unicode_text_preserves_original_offsets() {
        let name = extract_collection_name("CREATE TYPEGUARD rpﬀﬀ ON metrics (v INT)")
            .expect("collection name should parse");
        assert_eq!(name, "metrics");
    }

    /// A declared type the engine cannot resolve stops the declaration.
    ///
    /// The guard would otherwise be stored and fail every later write.
    /// `TIMESTAMP GARBAGE` covers the trailing-word case, which resolving the
    /// leading token alone would read as `TIMESTAMP`.
    #[test]
    fn unresolvable_field_type_is_refused_at_declaration() {
        for declaration in ["gadget WIDGET", "at TIMESTAMP GARBAGE"] {
            let error = parse_single_field(declaration)
                .expect_err("an unresolvable declared type must be refused");
            assert_eq!(error.sqlstate, "42601", "on {declaration}");
        }
    }

    /// Every spelling the engine resolves stays accepted at declaration.
    #[test]
    fn every_resolvable_field_type_is_accepted_at_declaration() {
        for declaration in [
            "a INT2",
            "b INT4",
            "c INT8",
            "d SMALLINT",
            "e FLOAT4",
            "f FLOAT8",
            "g FLOAT32",
            "h DOUBLE PRECISION",
            "i JSONB",
            "j SYSTEM_TIMESTAMP",
            "k VARCHAR(255)",
            "l DECIMAL(10, 2)",
            "m TIMESTAMP WITH TIME ZONE",
            "n TIMESTAMP WITHOUT TIME ZONE",
            "o OBJECT",
            "p ARRAY<STRING>",
            "q STRING|NULL",
            "r VECTOR(384)",
            "s STRING REQUIRED CHECK (s <> '')",
        ] {
            parse_single_field(declaration)
                .unwrap_or_else(|e| panic!("{declaration} must parse: {}", e.message));
        }
    }

    #[test]
    fn field_keywords_after_unicode_default_preserve_original_offsets() {
        let field = parse_single_field("label STRING DEFAULT 'ﬀﬀ' CHECK (label <> '') REQUIRED")
            .expect("typeguard field should parse");
        assert_eq!(field.type_expr, "STRING");
        assert_eq!(field.default_expr.as_deref(), Some("'ﬀﬀ'"));
        assert_eq!(field.check_expr.as_deref(), Some("label <> ''"));
        assert!(field.required);
    }

    /// Every predicate form the write path enforces is accepted in a CHECK.
    #[test]
    fn check_predicates_are_accepted() {
        for declaration in [
            "email STRING CHECK (email LIKE '%@%')",
            "email STRING CHECK (email NOT ILIKE '%@spam.%')",
            "role STRING CHECK (role IN ('admin', 'user'))",
            "age INT CHECK (age BETWEEN 0 AND 150)",
            "code STRING CHECK (legacy IS NULL OR code IS NOT NULL)",
        ] {
            parse_single_field(declaration)
                .unwrap_or_else(|e| panic!("{declaration} must parse: {}", e.message));
        }
    }

    /// A CHECK the write path cannot parse is refused at declaration.
    #[test]
    fn an_unparsable_check_is_refused() {
        let error = parse_single_field("x INT CHECK (x >)").expect_err("refused");
        assert!(error.message.contains("CHECK"), "{}", error.message);
    }

    #[test]
    fn quoted_structure_is_text() {
        let list =
            extract_outer_parens("ON c (a TEXT DEFAULT ')', b TEXT DEFAULT 'x, CHECK (')").unwrap();
        let guards = parse_field_list(&list).unwrap();
        assert_eq!(guards.len(), 2);
        assert_eq!(guards[0].default_expr.as_deref(), Some("')'"));
        assert_eq!(guards[1].default_expr.as_deref(), Some("'x, CHECK ('"));
        assert!(guards[1].check_expr.is_none());
    }
}
