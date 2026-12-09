// SPDX-License-Identifier: Apache-2.0

//! Lowering helpers for PG full-text search surface operators.
//!
//! These functions are called from `resolver/expr.rs` to lower PG FTS
//! operators/casts to internal `SqlExpr::Function` nodes before the generic
//! expression lowering path runs.

use sqlparser::ast::{self, Expr, FunctionArg, FunctionArgExpr};

use crate::parser::normalize::normalize_ident;
use crate::types_expr::{SqlExpr, SqlValue};

/// Known built-in text search configuration names matching `nodedb_fts::index::analyzer_config`.
const KNOWN_FTS_CONFIGS: &[&str] = &[
    "standard",
    "simple",
    "keyword",
    "cjk",
    "cjk_bigram",
    "ngram",
    "edge_ngram",
    "english",
    "en",
    "german",
    "de",
    "french",
    "fr",
    "spanish",
    "es",
    "italian",
    "it",
    "portuguese",
    "pt",
    "dutch",
    "nl",
    "swedish",
    "sv",
    "norwegian",
    "no",
    "danish",
    "da",
    "finnish",
    "fi",
    "russian",
    "ru",
    "turkish",
    "tr",
    "hungarian",
    "hu",
    "romanian",
    "ro",
    "arabic",
    "ar",
    "hindi",
    "hi",
    "hebrew",
    "he",
    "thai",
    "th",
    "vietnamese",
    "vi",
    "indonesian",
    "id",
    "chinese",
    "zh",
    "japanese",
    "ja",
    "korean",
    "ko",
    "czech",
    "cs",
    "polish",
    "pl",
    "greek",
    "el",
];

/// Lower `col @@ query_expr` to `pg_fts_match(col, query_expr)`.
pub fn lower_pg_fts_match(col: SqlExpr, query_expr: SqlExpr) -> SqlExpr {
    SqlExpr::Function {
        name: "pg_fts_match".into(),
        args: vec![col, query_expr],
        distinct: false,
    }
}

/// Lower `to_tsquery('...')` / `to_tsquery(lang, '...')` args.
///
/// The caller (resolver) has already converted the function args; this just
/// wraps them in a `pg_to_tsquery` function call.
pub fn lower_pg_to_tsquery(args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function {
        name: "pg_to_tsquery".into(),
        args,
        distinct: false,
    }
}

/// Lower `plainto_tsquery('...')` / `plainto_tsquery(lang, '...')` args.
pub fn lower_pg_plainto_tsquery(args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function {
        name: "pg_plainto_tsquery".into(),
        args,
        distinct: false,
    }
}

/// Lower `phraseto_tsquery('...')` args.
///
/// The resulting `pg_phraseto_tsquery` call is evaluated by the executor
/// to `FtsQuery::Phrase`, which is then rejected with `Unsupported`.
pub fn lower_phraseto_tsquery(args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function {
        name: "pg_phraseto_tsquery".into(),
        args,
        distinct: false,
    }
}

/// Lower `websearch_to_tsquery('...')` / `websearch_to_tsquery(lang, '...')` args.
pub fn lower_pg_websearch_to_tsquery(args: Vec<SqlExpr>) -> SqlExpr {
    SqlExpr::Function {
        name: "pg_websearch_to_tsquery".into(),
        args,
        distinct: false,
    }
}

/// Normalize all four PostgreSQL `ts_headline` overloads into canonical
/// `pg_ts_headline(document, query[, options[, config]])` order:
/// - 2 args `(doc, query)` -> `[doc, query]`
/// - 4 args `(config, doc, query, options)` -> `[doc, query, options, config]`
/// - 3 args: disambiguate `(config, doc, query)` vs `(doc, query, options)`.
///   Config-first inserts `""` (empty options, distinct from explicit `NULL`)
///   before `config`.
pub fn lower_pg_ts_headline(raw_args: &[FunctionArg], args: Vec<SqlExpr>) -> SqlExpr {
    let normalized = match args.len() {
        4 => {
            let mut it = args.into_iter();
            match (it.next(), it.next(), it.next(), it.next()) {
                (Some(cfg), Some(doc), Some(query), Some(opts)) => vec![doc, query, opts, cfg],
                _ => Vec::new(),
            }
        }
        3 => {
            let mut it = args.into_iter();
            match (it.next(), it.next(), it.next()) {
                (Some(a0), Some(a1), Some(a2)) => {
                    if is_config_first_three_arg(raw_args, &a0, &a1, &a2) {
                        vec![
                            a1,
                            a2,
                            SqlExpr::Literal(SqlValue::String(String::new())),
                            a0,
                        ]
                    } else {
                        vec![a0, a1, a2]
                    }
                }
                _ => Vec::new(),
            }
        }
        _ => args,
    };
    SqlExpr::Function {
        name: "pg_ts_headline".into(),
        args: normalized,
        distinct: false,
    }
}

fn raw_arg_expr(arg: &FunctionArg) -> Option<&Expr> {
    let mut expr = match arg {
        FunctionArg::Unnamed(FunctionArgExpr::Expr(e))
        | FunctionArg::Named {
            arg: FunctionArgExpr::Expr(e),
            ..
        } => e,
        _ => return None,
    };
    while let Expr::Nested(inner) = expr {
        expr = inner.as_ref();
    }
    Some(expr)
}

fn is_config_first_three_arg(
    raw_args: &[FunctionArg],
    a0: &SqlExpr,
    a1: &SqlExpr,
    a2: &SqlExpr,
) -> bool {
    let raw0 = raw_args.first().and_then(raw_arg_expr);
    let raw1 = raw_args.get(1).and_then(raw_arg_expr);
    let raw2 = raw_args.get(2).and_then(raw_arg_expr);

    if is_regconfig_ast(raw0) {
        return true;
    }
    let query2 = is_tsquery_arg(raw2, a2);
    let query1 = is_tsquery_arg(raw1, a1);
    if query2 && !query1 {
        return true;
    }
    if query1 || looks_like_headline_options(a2) {
        return false;
    }
    is_known_fts_config(a0)
}

fn is_regconfig_ast(expr: Option<&Expr>) -> bool {
    let Some(expr) = expr else {
        return false;
    };
    match expr {
        Expr::Cast { data_type, .. } | Expr::TypedString(ast::TypedString { data_type, .. }) => {
            let dt = format!("{data_type}").trim().to_ascii_lowercase();
            matches!(dt.as_str(), "regconfig" | "pg_catalog.regconfig")
        }
        _ => false,
    }
}

fn is_tsquery_arg(raw: Option<&Expr>, converted: &SqlExpr) -> bool {
    if let Some(expr) = raw {
        let raw_match = match expr {
            Expr::Cast { data_type, .. }
            | Expr::TypedString(ast::TypedString { data_type, .. }) => {
                let dt = format!("{data_type}").trim().to_ascii_lowercase();
                matches!(dt.as_str(), "tsquery" | "pg_catalog.tsquery")
            }
            Expr::Function(f) => {
                let name = f
                    .name
                    .0
                    .last()
                    .and_then(|p| match p {
                        ast::ObjectNamePart::Identifier(i) => Some(normalize_ident(i)),
                        _ => None,
                    })
                    .unwrap_or_default();
                matches!(
                    name.as_str(),
                    "to_tsquery" | "plainto_tsquery" | "phraseto_tsquery" | "websearch_to_tsquery"
                )
            }
            _ => false,
        };
        if raw_match {
            return true;
        }
    }
    is_tsquery_converted(converted)
}

fn is_tsquery_converted(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Function { name, .. } => matches!(
            name.as_str(),
            "pg_to_tsquery"
                | "pg_plainto_tsquery"
                | "pg_phraseto_tsquery"
                | "pg_websearch_to_tsquery"
        ),
        SqlExpr::Cast { expr, .. } => is_tsquery_converted(expr),
        _ => false,
    }
}

fn looks_like_headline_options(expr: &SqlExpr) -> bool {
    let SqlExpr::Literal(SqlValue::String(s)) = expr else {
        return false;
    };
    s.split(',').any(|part| {
        part.split_once('=').is_some_and(|(k, _)| {
            let key = k.trim();
            !key.is_empty() && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        })
    })
}

fn is_known_fts_config(expr: &SqlExpr) -> bool {
    let SqlExpr::Literal(SqlValue::String(s)) = expr else {
        return false;
    };
    let trimmed = s.trim();
    let stripped = if trimmed.len() >= "pg_catalog.".len()
        && trimmed[.."pg_catalog.".len()].eq_ignore_ascii_case("pg_catalog.")
    {
        &trimmed["pg_catalog.".len()..]
    } else {
        trimmed
    };
    let lower = stripped.trim().to_ascii_lowercase();
    KNOWN_FTS_CONFIGS.contains(&lower.as_str())
        || lower.starts_with("ngram:")
        || lower.starts_with("edge_ngram:")
}
