// SPDX-License-Identifier: BUSL-1.1

//! CONVERT COLLECTION statement text parsed into a target type and columns.
//!
//! A column definition is `name TYPE [NOT NULL] [PRIMARY KEY] [DEFAULT expr]`.
//! The `DEFAULT` clause is validated here and stored on the created column, so
//! a later insert that omits the column takes its value.

use nodedb_sql::ddl_ast::collection_type::{find_top_level_keyword, parse_column_type_str_full};
use nodedb_sql::parser::preprocess::lex::{
    find_ascii_case_insensitive, find_ascii_case_insensitive_from,
};

use crate::control::server::shared::ddl::sql_parse::{parse_ident_token, split_values};

use super::super::super::result::DdlError;
use super::super::column_default::{DeclaredColumn, validate_column_default};
use super::support::err;
use super::type_map::sql_type_to_column_type;

/// Parse CONVERT COLLECTION SQL.
///
/// Returns `(collection_name, target_type, explicit_columns)`.
/// `explicit_columns` is `None` for `TO document` or `TO strict` without parens.
pub(super) fn parse_convert_sql(
    sql: &str,
) -> Result<
    (
        String,
        String,
        Option<Vec<nodedb_types::columnar::ColumnDef>>,
    ),
    DdlError,
> {
    // Extract collection name: CONVERT COLLECTION <name> TO ...
    let coll_pos = find_ascii_case_insensitive(sql, "COLLECTION ")
        .ok_or_else(|| err("42601", "expected COLLECTION keyword"))?;
    let after_coll = sql[coll_pos + 11..].trim_start();
    let collection = parse_ident_token(
        after_coll
            .split_whitespace()
            .next()
            .ok_or_else(|| err("42601", "missing collection name"))?,
    )?;

    // Extract target type: TO <type>
    let to_pos = find_ascii_case_insensitive_from(sql, " TO ", coll_pos + 11)
        .ok_or_else(|| err("42601", "expected TO <type> clause"))?;
    let after_to = sql[to_pos + 4..].trim_start();
    let target_type = after_to
        .split_whitespace()
        .next()
        .ok_or_else(|| err("42601", "missing target type after TO"))?
        .to_lowercase()
        .trim_matches('(')
        .to_string();

    match target_type.as_str() {
        "document_schemaless" => Ok((collection, "document_schemaless".into(), None)),
        "document_strict" | "kv" => {
            if after_to.contains('(') {
                let cols = parse_column_defs(after_to)?;
                Ok((collection, target_type, Some(cols)))
            } else {
                Ok((collection, target_type, None))
            }
        }
        "document" | "doc" => Err(err(
            "42601",
            "deprecated target type 'document'; use 'document_schemaless'",
        )),
        "strict" => Err(err(
            "42601",
            "deprecated target type 'strict'; use 'document_strict'",
        )),
        "key_value" | "keyvalue" => Err(err("42601", "deprecated target type; use 'kv'")),
        other => Err(err(
            "42601",
            format!(
                "unsupported target type: '{other}' \
                 (expected document_schemaless, document_strict, kv)"
            ),
        )),
    }
}

/// Words that end a type spelling in a CONVERT column definition.
const COLUMN_MODIFIER_KEYWORDS: [&str; 6] = ["NOT", "NULL", "NOTNULL", "PRIMARY", "KEY", "DEFAULT"];

/// Parse `(col1 TYPE, col2 TYPE, ...)` into `Vec<ColumnDef>`.
fn parse_column_defs(s: &str) -> Result<Vec<nodedb_types::columnar::ColumnDef>, DdlError> {
    use nodedb_types::columnar::ColumnDef;

    let open = s
        .find('(')
        .ok_or_else(|| err("42601", "expected (column definitions) after type"))?;
    let close = s
        .rfind(')')
        .ok_or_else(|| err("42601", "missing closing parenthesis"))?;
    if close <= open {
        return Err(err("42601", "empty column definitions"));
    }

    let inner = &s[open + 1..close];
    let mut columns: Vec<ColumnDef> = Vec::new();

    // The list splits on top-level commas, so a parameter list keeps its own
    // comma and `amount DECIMAL(10, 2)` stays one column definition.
    for part in split_values(inner).map_err(|detail| err("42601", detail))? {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let name_token = part.split_whitespace().next().ok_or_else(|| {
            err(
                "42601",
                format!("expected 'name TYPE' in column def: {part}"),
            )
        })?;
        let (head, tail, default_expr) = split_column_default(part, name_token)?;
        // The modifier scan reads the definition without its DEFAULT
        // expression, so `NOT NULL` written after the clause still lands.
        let declaration = format!("{head} {tail}");
        let tokens: Vec<&str> = declaration.split_whitespace().collect();
        if tokens.len() < 2 {
            return Err(err(
                "42601",
                format!("expected 'name TYPE' in column def: {part}"),
            ));
        }
        let col_name = parse_ident_token(tokens[0])?;
        // The type spelling runs from the second token to the first modifier
        // word, so `TIMESTAMP WITH TIME ZONE` resolves whole.
        let type_end = tokens[1..]
            .iter()
            .position(|token| {
                COLUMN_MODIFIER_KEYWORDS
                    .iter()
                    .any(|keyword| token.eq_ignore_ascii_case(keyword))
            })
            .map(|offset| offset + 1)
            .unwrap_or(tokens.len());
        if type_end < 2 {
            return Err(err(
                "42601",
                format!("expected 'name TYPE' in column def: {part}"),
            ));
        }
        let col_type = tokens[1..type_end].join(" ").to_uppercase();
        let nullable = !tokens
            .windows(2)
            .any(|w| w[0].eq_ignore_ascii_case("NOT") && w[1].eq_ignore_ascii_case("NULL"))
            && !tokens.iter().any(|t| t.eq_ignore_ascii_case("NOTNULL"));
        let primary_key = tokens
            .windows(2)
            .any(|w| w[0].eq_ignore_ascii_case("PRIMARY") && w[1].eq_ignore_ascii_case("KEY"));

        let ct = sql_type_to_column_type(&col_type)?;
        let mut col = if nullable {
            ColumnDef::nullable(col_name, ct)
        } else {
            ColumnDef::required(col_name, ct)
        }
        .with_declared_width(&col_type);
        if primary_key {
            col = col.with_primary_key();
        }
        if let Some(expr) = default_expr {
            validate_column_default(
                &DeclaredColumn {
                    name: &col.name,
                    declared_type: &col_type,
                    primary_key,
                },
                &expr,
            )?;
            col = col.with_default(expr);
        }
        columns.push(col);
    }

    if columns.is_empty() {
        return Err(err("42601", "at least one column required"));
    }

    Ok(columns)
}

/// Split a column definition around its `DEFAULT` clause.
///
/// Returns the text before the keyword, the text after the expression, and
/// the expression itself. The clause is read by
/// `parse_column_type_str_full`, the parser `CREATE COLLECTION` reads a
/// column `DEFAULT` with, so both statements accept one syntax.
fn split_column_default<'a>(
    part: &'a str,
    name_token: &str,
) -> Result<(&'a str, &'a str, Option<String>), DdlError> {
    let after_name = &part[name_token.len()..];
    let Some(offset) = find_top_level_keyword(after_name, "DEFAULT") else {
        return Ok((part, "", None));
    };
    let (_, _, _, default_expr) = parse_column_type_str_full(after_name);
    let expr = default_expr.ok_or_else(|| {
        err(
            "42601",
            format!("DEFAULT needs an expression in column def: {part}"),
        )
    })?;
    let after_keyword = after_name[offset + "DEFAULT".len()..].trim();
    let Some(tail) = after_keyword.strip_prefix(expr.as_str()) else {
        return Err(err(
            "42601",
            format!("DEFAULT clause is malformed in column def: {part}"),
        ));
    };
    Ok((&part[..name_token.len() + offset], tail, Some(expr)))
}

#[cfg(test)]
#[path = "column_defs_tests.rs"]
mod tests;
