// SPDX-License-Identifier: Apache-2.0

//! `StrictSchema` construction for the strict-document engine.

use std::str::FromStr;

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

use crate::error::SqlError;

use super::type_str::parse_column_type_str_full;

/// Build a `StrictSchema` from pre-extracted `(name, type_str)` column pairs.
///
/// Auto-inserts a `_rowid INT64 PRIMARY KEY` if no PRIMARY KEY is declared.
/// Returns `Err` if `columns` is empty or any type string is unknown.
pub(crate) fn build_strict_schema(
    columns: &[(String, String)],
    bitemporal: bool,
) -> Result<StrictSchema, SqlError> {
    if columns.is_empty() {
        return Err(SqlError::Parse {
            detail: "document_strict requires at least one column".to_string(),
        });
    }

    let mut col_defs: Vec<ColumnDef> = Vec::with_capacity(columns.len());
    for (name, type_str) in columns {
        let (bare_type, is_pk, is_not_null, default_expr) = parse_column_type_str_full(type_str);
        let column_type = ColumnType::from_str(&bare_type).map_err(
            |e: nodedb_types::columnar::ColumnTypeParseError| SqlError::Parse {
                detail: e.to_string(),
            },
        )?;
        let nullable = !is_not_null && !is_pk;
        let mut col = if nullable {
            ColumnDef::nullable(name.clone(), column_type)
        } else {
            ColumnDef::required(name.clone(), column_type)
        }
        .with_declared_width(&bare_type);
        if is_pk {
            col = col.with_primary_key();
        }
        if let Some(expr) = default_expr {
            col = col.with_default(expr);
        }

        // GENERATED ALWAYS AS: store the expression and honor explicit top-level NOT NULL.
        if let Some(clause) = super::generated::parse_generated_clause(type_str)? {
            col.generated_expr = Some(clause.expr_json);
            col.generated_deps = clause.deps;
            col.nullable = !is_pk && !has_top_level_not_null(type_str);
        }

        col_defs.push(col);
    }

    if !col_defs.iter().any(|c| c.primary_key) {
        col_defs.insert(
            0,
            ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
        );
    }

    if bitemporal {
        StrictSchema::new_bitemporal(col_defs).map_err(|e| SqlError::Parse {
            detail: e.to_string(),
        })
    } else {
        StrictSchema::new(col_defs).map_err(|e| SqlError::Parse {
            detail: e.to_string(),
        })
    }
}

/// True when `NOT NULL` appears at paren depth 0 outside quotes (ignoring
/// `IS NOT NULL` inside a `GENERATED ALWAYS AS (...)` expression).
fn has_top_level_not_null(type_str: &str) -> bool {
    const KW: &[u8] = b"NOT NULL";
    let bytes = type_str.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0
                && (i == 0 || bytes[i - 1].is_ascii_whitespace() || bytes[i - 1] == b')')
                && bytes
                    .get(i..i + KW.len())
                    .is_some_and(|w| w.eq_ignore_ascii_case(KW))
                && bytes
                    .get(i + KW.len())
                    .is_none_or(|next| next.is_ascii_whitespace() || *next == b',') =>
            {
                return true;
            }
            _ => {}
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{FloatWidth, IntWidth};

    use super::*;

    #[test]
    fn schema_records_each_declared_numeric_width() {
        let columns: Vec<(String, String)> = [
            ("id", "TEXT PRIMARY KEY"),
            ("s", "SMALLINT NOT NULL"),
            ("i", "INT"),
            ("b", "BIGINT"),
            ("r", "REAL"),
            ("d", "DOUBLE PRECISION"),
            ("t", "TEXT"),
        ]
        .into_iter()
        .map(|(name, declared)| (name.to_string(), declared.to_string()))
        .collect();
        let schema = build_strict_schema(&columns, false).expect("valid schema");
        let width = |name: &str| {
            let column = schema
                .columns
                .iter()
                .find(|c| c.name == name)
                .expect("column present");
            (column.int_width, column.float_width)
        };
        assert_eq!(width("s"), (Some(IntWidth::I16), None));
        assert_eq!(width("i"), (Some(IntWidth::I32), None));
        assert_eq!(width("b"), (Some(IntWidth::I64), None));
        assert_eq!(width("r"), (None, Some(FloatWidth::F32)));
        assert_eq!(width("d"), (None, Some(FloatWidth::F64)));
        assert_eq!(width("t"), (None, None));
    }

    #[test]
    fn generated_columns_preserve_explicit_not_null_only_at_top_level() {
        let cols: Vec<(String, String)> = [
            ("id", "INT PRIMARY KEY"),
            ("a", "INT"),
            ("b", "INT"),
            ("gen_nullable", "INT GENERATED ALWAYS AS (a + b) STORED"),
            ("gen_nn_before", "INT NOT NULL GENERATED ALWAYS AS (a + b) STORED"),
            ("gen_nn_after", "INT GENERATED ALWAYS AS (a + b) STORED NOT NULL"),
            ("gen_nn_tight", "INT GENERATED ALWAYS AS (a + b)NOT NULL"),
            (
                "gen_inner_not_null",
                "INT GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
            ),
            (
                "gen_both_not_null",
                "INT NOT NULL GENERATED ALWAYS AS (CASE WHEN a IS NOT NULL THEN 1 ELSE 0 END) STORED",
            ),
        ]
        .into_iter()
        .map(|(n, d)| (n.to_string(), d.to_string()))
        .collect();
        let schema = build_strict_schema(&cols, false).expect("valid schema");
        let is_nullable = |name: &str| {
            schema
                .columns
                .iter()
                .find(|c| c.name == name)
                .expect("column present")
                .nullable
        };
        assert!(is_nullable("gen_nullable"));
        assert!(!is_nullable("gen_nn_before"));
        assert!(!is_nullable("gen_nn_after"));
        assert!(!is_nullable("gen_nn_tight"));
        assert!(is_nullable("gen_inner_not_null"));
        assert!(!is_nullable("gen_both_not_null"));
    }
}
