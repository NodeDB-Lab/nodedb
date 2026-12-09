// SPDX-License-Identifier: Apache-2.0

//! Executor implementations for PG FTS surface functions.
//!
//! These functions are evaluated at row-scan time via `eval_function`.
//! They operate on `nodedb_types::Value` arguments and return `Value`.
//!
//! `pg_fts_match` performs a simple contains-all-terms check suitable for
//! scalar filter evaluation.  The high-performance BM25 index path is
//! triggered by the planner (`SearchTrigger::TextMatch`) and never reaches
//! this executor for indexed collections.
//!
//! `pg_phraseto_tsquery` and any call producing `FtsQuery::Phrase/Not` are
//! evaluated here but immediately return `Value::Null` — those variants are
//! detected and rejected with `Unsupported` earlier in the planning stack
//! whenever the query reaches the planner.  At the executor level they are
//! surfaced as `Null` so outer expressions degrade gracefully rather than
//! panicking.

use nodedb_types::Value;

use super::super::shared::{req_int_arg, req_num_arg, req_text_arg};
use crate::expr::EvalError;

/// Dispatch entry for PG FTS functions.  Returns `None` for unrecognised names.
pub fn try_eval_fts(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    match name {
        "pg_fts_match" => Some(eval_pg_fts_match(args)),
        "pg_to_tsquery" => Some(eval_tsquery_passthrough("pg_to_tsquery", args)),
        "pg_plainto_tsquery" => Some(eval_tsquery_passthrough("pg_plainto_tsquery", args)),
        "pg_websearch_to_tsquery" => {
            Some(eval_tsquery_passthrough("pg_websearch_to_tsquery", args))
        }
        "pg_phraseto_tsquery" => Some(eval_phraseto_tsquery(args)),
        "pg_to_tsvector" => Some(eval_to_tsvector(args)),
        "pg_ts_rank" => Some(eval_pg_ts_rank(args)),
        "pg_ts_headline" => Some(eval_pg_ts_headline(args)),
        _ => None,
    }
}

fn eval_phraseto_tsquery(args: &[Value]) -> Result<Value, EvalError> {
    for idx in 0..args.len().min(2) {
        req_text_arg(args, idx, "pg_phraseto_tsquery")?;
    }
    Ok(Value::Null)
}

fn eval_to_tsvector(args: &[Value]) -> Result<Value, EvalError> {
    if args.is_empty() {
        return Ok(Value::Null);
    }
    if args.len() >= 2 {
        if req_text_arg(args, 0, "pg_to_tsvector")?.is_none() {
            return Ok(Value::Null);
        }
        return req_text_arg(args, 1, "pg_to_tsvector")
            .map(|opt| opt.map_or(Value::Null, Value::String));
    }
    req_text_arg(args, 0, "pg_to_tsvector").map(|opt| opt.map_or(Value::Null, Value::String))
}

fn eval_pg_ts_rank(args: &[Value]) -> Result<Value, EvalError> {
    if args.len() < 2 {
        return Ok(Value::Null);
    }
    if req_text_arg(args, 0, "pg_ts_rank")?.is_none()
        || req_text_arg(args, 1, "pg_ts_rank")?.is_none()
    {
        return Ok(Value::Null);
    }
    if let Some(weights) = args.get(2) {
        match weights {
            Value::Null => return Ok(Value::Null),
            Value::Array(_) => {}
            _ => {
                req_num_arg(args, 2, "pg_ts_rank")?;
            }
        }
    }
    if args.len() >= 4 && req_int_arg(args, 3, "pg_ts_rank")?.is_none() {
        return Ok(Value::Null);
    }
    Ok(Value::Float(0.0))
}

/// `pg_fts_match(document_text, tsquery_text)` → Bool.
///
/// Performs an AND-first containment check: splits the tsquery into terms
/// (stripping `&`, `|`, `!`, `:*`) and returns `true` when all terms are
/// present (case-insensitive substring match) in the document text.
///
/// This is the scalar fallback used when there is no BM25 index; the indexed
/// path is handled by `SearchTrigger::TextMatch` in the planner.
fn eval_pg_fts_match(args: &[Value]) -> Result<Value, EvalError> {
    let Some(doc) = req_text_arg(args, 0, "pg_fts_match")? else {
        return Ok(Value::Null);
    };
    let Some(query) = req_text_arg(args, 1, "pg_fts_match")? else {
        return Ok(Value::Null);
    };
    let doc = doc.to_ascii_lowercase();
    let terms = extract_terms(&query);
    if terms.is_empty() {
        return Ok(Value::Bool(false));
    }
    Ok(Value::Bool(terms.iter().all(|t| doc.contains(t.as_str()))))
}

/// Extract searchable terms from a tsquery string by stripping operators.
fn extract_terms(query: &str) -> Vec<String> {
    query
        .split(['&', '|', '!', '(', ')'])
        .flat_map(|s| s.split_whitespace())
        .map(|s| s.trim_end_matches(":*").to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .collect()
}

/// `pg_to_tsquery` / `pg_plainto_tsquery` / `pg_websearch_to_tsquery` at scalar level.
///
/// These functions produce a tsquery text value.  The last argument is the
/// query string (optional first argument is the language, which is ignored at
/// the scalar layer — language configuration is handled at the index level).
fn eval_tsquery_passthrough(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    if args.is_empty() {
        return Ok(Value::Null);
    }
    if args.len() >= 2 {
        if req_text_arg(args, 0, function)?.is_none() {
            return Ok(Value::Null);
        }
        return req_text_arg(args, 1, function).map(|opt| opt.map_or(Value::Null, Value::String));
    }
    req_text_arg(args, 0, function).map(|opt| opt.map_or(Value::Null, Value::String))
}

/// `pg_ts_headline(document, query[, options])` → String.
///
/// Returns a snippet of the document with matched query terms marked.
/// Uses simple term highlighting: matches are wrapped in `<b>…</b>`.
fn eval_pg_ts_headline(args: &[Value]) -> Result<Value, EvalError> {
    let Some(doc) = req_text_arg(args, 0, "pg_ts_headline")? else {
        return Ok(Value::Null);
    };
    let Some(query) = req_text_arg(args, 1, "pg_ts_headline")? else {
        return Ok(Value::Null);
    };
    if args.len() >= 3 && req_text_arg(args, 2, "pg_ts_headline")?.is_none() {
        return Ok(Value::Null);
    }
    let terms = extract_terms(&query);
    if terms.is_empty() {
        return Ok(Value::String(doc));
    }

    // Build a simple highlight: find first sentence/window that contains a
    // matched term and wrap occurrences in <b>…</b>.
    let lower_doc = doc.to_ascii_lowercase();
    let mut result = doc.clone();
    // Apply replacements in reverse order of byte offset to preserve positions.
    let mut replacements: Vec<(usize, usize)> = Vec::new();
    for term in &terms {
        let mut search_from = 0;
        while let Some(pos) = lower_doc[search_from..].find(term.as_str()) {
            let abs_pos = search_from + pos;
            replacements.push((abs_pos, abs_pos + term.len()));
            search_from = abs_pos + term.len();
        }
    }
    // Merge overlapping or adjacent byte ranges, then replace in reverse order
    // so earlier byte offsets remain valid across insertions.
    let merged = merge_ranges(replacements);
    for (start, end) in merged.into_iter().rev() {
        if let Some(matched) = result.get(start..end).map(str::to_owned) {
            result.replace_range(start..end, &format!("<b>{matched}</b>"));
        }
    }
    Ok(Value::String(result))
}

fn merge_ranges(mut ranges: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    if ranges.is_empty() {
        return ranges;
    }
    ranges.sort_unstable();
    let mut merged = Vec::with_capacity(ranges.len());
    let mut current = ranges[0];
    for (start, end) in ranges.into_iter().skip(1) {
        if start <= current.1 {
            current.1 = current.1.max(end);
        } else {
            merged.push(current);
            current = (start, end);
        }
    }
    merged.push(current);
    merged
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Value {
        Value::String(v.to_string())
    }

    #[test]
    fn fts_match_all_present() {
        let result = eval_pg_fts_match(&[
            s("The quick brown fox jumps over the lazy dog"),
            s("quick & fox"),
        ])
        .unwrap();
        assert_eq!(result, Value::Bool(true));
    }

    #[test]
    fn fts_match_missing_term() {
        let result = eval_pg_fts_match(&[s("The quick brown fox"), s("quick & cat")]).unwrap();
        assert_eq!(result, Value::Bool(false));
    }

    #[test]
    fn fts_match_prefix_stripped() {
        let result = eval_pg_fts_match(&[s("rustlang is great"), s("rust:*")]).unwrap();
        assert_eq!(result, Value::Bool(true));
    }

    #[test]
    fn fts_match_null_doc() {
        let result = eval_pg_fts_match(&[Value::Null, s("query")]).unwrap();
        assert_eq!(result, Value::Null);
    }

    #[test]
    fn tsquery_passthrough_one_arg() {
        let result = eval_tsquery_passthrough("pg_to_tsquery", &[s("rust & lang")]).unwrap();
        assert_eq!(result, s("rust & lang"));
    }

    #[test]
    fn tsquery_passthrough_two_args_uses_second() {
        let result = eval_tsquery_passthrough("pg_to_tsquery", &[s("english"), s("rust")]).unwrap();
        assert_eq!(result, s("rust"));
    }

    #[test]
    fn ts_headline_wraps_terms() {
        let result =
            eval_pg_ts_headline(&[s("The quick brown fox jumps"), s("quick & fox")]).unwrap();
        match result {
            Value::String(s) => {
                assert!(s.contains("<b>quick</b>") || s.contains("<b>fox</b>"));
            }
            other => panic!("expected String, got {other:?}"),
        }
    }

    #[test]
    fn ts_headline_merges_overlapping_and_adjacent_utf8_matches() {
        // Overlapping prefix + suffix across multi-byte UTF-8 characters.
        assert_eq!(
            eval_pg_ts_headline(&[s("xαβ"), s("xαβ & αβ")]).unwrap(),
            s("<b>xαβ</b>")
        );
        assert_eq!(
            eval_pg_ts_headline(&[s("αβγ"), s("αβ & βγ")]).unwrap(),
            s("<b>αβγ</b>")
        );
        assert_eq!(
            eval_pg_ts_headline(&[s("éa"), s("éa & a")]).unwrap(),
            s("<b>éa</b>")
        );
        // Nested range where shorter term appears first.
        assert_eq!(
            eval_pg_ts_headline(&[s("αβγ"), s("α & αβγ")]).unwrap(),
            s("<b>αβγ</b>")
        );
        // Adjacent multi-byte ranges collapse cleanly without malformed tags.
        assert_eq!(
            eval_pg_ts_headline(&[s("αβ"), s("α & β")]).unwrap(),
            s("<b>αβ</b>")
        );
        // Mixed ASCII case + disjoint and overlapping multi-byte matches.
        assert_eq!(
            eval_pg_ts_headline(&[s("Alpha αβγ and βγδ end"), s("alpha & αβ & βγ & δ")]).unwrap(),
            s("<b>Alpha</b> <b>αβγ</b> and <b>βγδ</b> end")
        );
    }
}
