// SPDX-License-Identifier: BUSL-1.1

//! Shared parsing helpers used across collection DDL sub-modules.
//!
//! Its sole external caller is `neutral::collection::alter::add_column`.

use nodedb_sql::ddl_ast::collection_type::{
    find_top_level_keyword, has_top_level_keyword, parse_column_type_str_full,
    parse_generated_clause,
};

/// Split a leading column identifier (bare word or `"..."` with doubled `""`
/// escapes) from the remainder of a column definition.
pub(crate) fn split_leading_identifier(s: &str) -> Option<(&str, &str)> {
    let trimmed = s.trim_start();
    let bytes = trimmed.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    if bytes[0] == b'"' {
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                let raw_name = &trimmed[..=i];
                let rest = trimmed[i + 1..].trim_start();
                return Some((raw_name, rest));
            }
            i += 1;
        }
        return None;
    }
    let end = trimmed.find(char::is_whitespace).unwrap_or(trimmed.len());
    Some((&trimmed[..end], trimmed[end..].trim_start()))
}

/// Parse a single column definition: `name TYPE [NOT NULL] [PRIMARY KEY] [DEFAULT expr]`
pub(crate) fn parse_origin_column_def(s: &str) -> crate::Result<nodedb_types::columnar::ColumnDef> {
    use nodedb_types::columnar::{ColumnDef, ColumnModifier, ColumnType};

    let s = s.trim();
    let (first, after_name) =
        split_leading_identifier(s).ok_or_else(|| crate::Error::BadRequest {
            detail: format!("column definition requires name and type, got: '{s}'"),
        })?;
    if after_name.is_empty() {
        return Err(crate::Error::BadRequest {
            detail: format!("column definition requires name and type, got: '{s}'"),
        });
    }

    let name = nodedb_sql::reserved::check_identifier(first).map_err(|error| {
        crate::Error::BadRequest {
            detail: error.to_string(),
        }
    })?;

    // Find the type string (may span tokens for VECTOR(dim) or TIMESTAMP WITH TIME ZONE).
    let type_end = [
        "NOT NULL",
        "NULL",
        "PRIMARY KEY",
        "DEFAULT",
        "GENERATED",
        "TIME_KEY",
        "SPATIAL_INDEX",
    ]
    .iter()
    .filter_map(|kw| find_top_level_keyword(after_name, kw))
    .min()
    .unwrap_or(after_name.len());
    let type_str = after_name[..type_end].trim();

    let column_type: ColumnType =
        type_str
            .parse()
            .map_err(|e: nodedb_types::columnar::ColumnTypeParseError| {
                crate::Error::BadRequest {
                    detail: e.to_string(),
                }
            })?;

    let (_, is_pk, is_not_null, default_expr) = parse_column_type_str_full(after_name);
    let nullable = !is_not_null && !is_pk;

    let mut col = if nullable {
        ColumnDef::nullable(name, column_type)
    } else {
        ColumnDef::required(name, column_type)
    }
    .with_declared_width(type_str);
    if is_pk {
        col = col.with_primary_key();
    }
    if let Some(d) = default_expr {
        col = col.with_default(d);
    }

    // GENERATED ALWAYS AS (expr): stored computed column.
    if let Some(clause) =
        parse_generated_clause(after_name).map_err(|e| crate::Error::BadRequest {
            detail: e.to_string(),
        })?
    {
        col.generated_expr = Some(clause.expr_json);
        col.generated_deps = clause.deps;
        col.nullable = !is_pk && !is_not_null;
    }

    // Column modifiers: TIME_KEY, SPATIAL_INDEX.
    if has_top_level_keyword(after_name, "TIME_KEY") {
        col.modifiers.push(ColumnModifier::TimeKey);
    }
    if has_top_level_keyword(after_name, "SPATIAL_INDEX") {
        col.modifiers.push(ColumnModifier::SpatialIndex);
    }

    Ok(col)
}
