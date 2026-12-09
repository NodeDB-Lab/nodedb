// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL-compatible `ts_headline` evaluator with analyzer configuration
//! lookup, stemming-aware matching, and NULL propagation.

use nodedb_fts::analyzer::language::stop_words;
use nodedb_fts::index::analyzer_config::analyzer_exists;
use nodedb_types::Value;
use rust_stemmers::{Algorithm, Stemmer};
use unicode_normalization::UnicodeNormalization;

use super::super::shared::req_text_arg;
use super::headline_options::{HEADLINE_FN, parse_options};
use super::headline_window::{
    WordSpan, highlight_no_match, merge_ranges, render_headline, tokenize_words,
};
use crate::expr::EvalError;

/// Canonical `pg_ts_headline(document, query[, options[, config]])` evaluator.
///
/// Any `NULL` among the provided arguments propagates `Value::Null`.
pub fn eval_pg_ts_headline(args: &[Value]) -> Result<Value, EvalError> {
    if args.len() < 2 || args.len() > 4 {
        return Err(EvalError::ArgumentValue {
            function: HEADLINE_FN,
            position: 1,
            reason: format!("expected 2 to 4 arguments, got {}", args.len()),
        });
    }
    let Some(doc) = req_text_arg(args, 0, HEADLINE_FN)? else {
        return Ok(Value::Null);
    };
    let Some(query) = req_text_arg(args, 1, HEADLINE_FN)? else {
        return Ok(Value::Null);
    };
    let opts_raw = match args.get(2) {
        Some(_) => match req_text_arg(args, 2, HEADLINE_FN)? {
            Some(s) => s,
            None => return Ok(Value::Null),
        },
        None => String::new(),
    };
    let config_raw = match args.get(3) {
        Some(_) => match req_text_arg(args, 3, HEADLINE_FN)? {
            Some(s) => Some(s),
            None => return Ok(Value::Null),
        },
        None => None,
    };

    let opts = parse_options(&opts_raw)?;
    let matcher = resolve_matcher(config_raw.as_deref())?;
    let terms = extract_query_terms(&query);
    if terms.is_empty() {
        return Ok(Value::String(highlight_no_match(&doc, &opts)));
    }

    let words = tokenize_words(&doc);
    let prepared = matcher.prepare(&terms);
    let mut matches = Vec::new();
    let mut word_term_hits: Vec<Vec<usize>> = vec![Vec::new(); words.len()];

    for (w_idx, word) in words.iter().enumerate() {
        let word_slice = &doc[word.start..word.end];
        let matched = prepared.matched_terms(word_slice, &terms);
        if !matched.is_empty() {
            matches.push((word.start, word.end));
            word_term_hits[w_idx] = matched;
        }
    }

    // Preserve UTF-8 multi-byte sub-word highlighting when no explicit analyzer
    // config overrides sub-word behavior (e.g. `αβ & βγ` matching `αβγ`).
    if config_raw.is_none() {
        collect_non_ascii_subword_matches(&doc, &terms, &words, &mut matches, &mut word_term_hits);
    }

    let merged = merge_ranges(matches);
    Ok(Value::String(render_headline(
        &doc,
        &words,
        &word_term_hits,
        &merged,
        &opts,
    )))
}

enum Matcher {
    Stemmed {
        algorithm: Algorithm,
        lang_code: &'static str,
        enforce_stops: bool,
    },
    Exact,
}

impl Matcher {
    fn prepare(&self, terms: &[QueryTerm]) -> PreparedMatcher {
        match self {
            Self::Exact => PreparedMatcher::Exact,
            Self::Stemmed {
                algorithm,
                lang_code,
                enforce_stops,
            } => {
                let stop_list = if *enforce_stops {
                    stop_words::stop_words(lang_code)
                } else {
                    &[]
                };
                let stemmer = Stemmer::create(*algorithm);
                let term_stems = terms
                    .iter()
                    .map(|term| {
                        let skip_stem = (*enforce_stops
                            && stop_list.contains(&term.folded_lower.as_str()))
                            || term.is_prefix
                            || term.is_cjk_or_non_ascii;
                        (!skip_stem).then(|| stemmer.stem(&term.folded_lower).into_owned())
                    })
                    .collect();
                PreparedMatcher::Stemmed {
                    stemmer,
                    stop_list,
                    enforce_stops: *enforce_stops,
                    term_stems,
                }
            }
        }
    }
}

enum PreparedMatcher {
    Stemmed {
        stemmer: Stemmer,
        stop_list: &'static [&'static str],
        enforce_stops: bool,
        term_stems: Vec<Option<String>>,
    },
    Exact,
}

impl PreparedMatcher {
    fn matched_terms(&self, word: &str, terms: &[QueryTerm]) -> Vec<usize> {
        let mut hits = Vec::new();
        match self {
            Self::Exact => {
                let lower = word.to_lowercase();
                for (idx, term) in terms.iter().enumerate() {
                    let ok = if term.is_prefix {
                        lower.starts_with(&term.raw_lower)
                    } else {
                        lower == term.raw_lower
                    };
                    if ok {
                        hits.push(idx);
                    }
                }
            }
            Self::Stemmed {
                stemmer,
                stop_list,
                enforce_stops,
                term_stems,
            } => {
                let folded = fold_diacritics_lower(word);
                if *enforce_stops && stop_list.contains(&folded.as_str()) {
                    return hits;
                }
                let raw_lower = word.to_lowercase();
                let word_stem = stemmer.stem(&folded);
                for (idx, term) in terms.iter().enumerate() {
                    if *enforce_stops && stop_list.contains(&term.folded_lower.as_str()) {
                        continue;
                    }
                    let ok = if term.is_prefix {
                        raw_lower.starts_with(&term.raw_lower)
                            || folded.starts_with(&term.folded_lower)
                    } else {
                        raw_lower == term.raw_lower
                            || term_stems[idx]
                                .as_deref()
                                .is_some_and(|stem| word_stem.as_ref() == stem)
                    };
                    if ok {
                        hits.push(idx);
                    }
                }
            }
        }
        hits
    }
}

fn resolve_matcher(config: Option<&str>) -> Result<Matcher, EvalError> {
    let Some(raw) = config else {
        return Ok(Matcher::Stemmed {
            algorithm: Algorithm::English,
            lang_code: "en",
            enforce_stops: false,
        });
    };
    let normalized = normalize_config_name(raw);
    if normalized.is_empty() || !analyzer_exists(&normalized) {
        return Err(EvalError::ArgumentValue {
            function: HEADLINE_FN,
            position: 4,
            reason: format!("text search configuration `{raw}` does not exist"),
        });
    }
    if let Some((algorithm, lang_code)) = snowball_algorithm(&normalized) {
        return Ok(Matcher::Stemmed {
            algorithm,
            lang_code,
            enforce_stops: true,
        });
    }
    Ok(Matcher::Exact)
}

fn normalize_config_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let stripped = if trimmed.len() >= "pg_catalog.".len()
        && trimmed[.."pg_catalog.".len()].eq_ignore_ascii_case("pg_catalog.")
    {
        &trimmed["pg_catalog.".len()..]
    } else {
        trimmed
    };
    stripped.trim().to_ascii_lowercase()
}

fn snowball_algorithm(lang: &str) -> Option<(Algorithm, &'static str)> {
    Some(match lang {
        "english" | "en" | "standard" => (Algorithm::English, "en"),
        "german" | "de" => (Algorithm::German, "de"),
        "french" | "fr" => (Algorithm::French, "fr"),
        "spanish" | "es" => (Algorithm::Spanish, "es"),
        "italian" | "it" => (Algorithm::Italian, "it"),
        "portuguese" | "pt" => (Algorithm::Portuguese, "pt"),
        "dutch" | "nl" => (Algorithm::Dutch, "nl"),
        "swedish" | "sv" => (Algorithm::Swedish, "sv"),
        "norwegian" | "no" => (Algorithm::Norwegian, "no"),
        "danish" | "da" => (Algorithm::Danish, "da"),
        "finnish" | "fi" => (Algorithm::Finnish, "fi"),
        "russian" | "ru" => (Algorithm::Russian, "ru"),
        "turkish" | "tr" => (Algorithm::Turkish, "tr"),
        "hungarian" | "hu" => (Algorithm::Hungarian, "hu"),
        "romanian" | "ro" => (Algorithm::Romanian, "ro"),
        "arabic" | "ar" => (Algorithm::Arabic, "ar"),
        _ => return None,
    })
}

struct QueryTerm {
    raw_lower: String,
    folded_lower: String,
    is_prefix: bool,
    is_cjk_or_non_ascii: bool,
}

fn extract_query_terms(query: &str) -> Vec<QueryTerm> {
    let mut terms = Vec::new();
    let mut chars = query.char_indices().peekable();
    let mut negated = false;

    while let Some((idx, ch)) = chars.next() {
        if ch.is_whitespace() || matches!(ch, '&' | '|' | '(' | ')') {
            if !matches!(ch, '(') {
                negated = false;
            }
            continue;
        }
        if ch == '!' {
            negated = !negated;
            continue;
        }
        if ch == '<' {
            while let Some(&(_, c)) = chars.peek() {
                chars.next();
                if c == '>' {
                    break;
                }
            }
            negated = false;
            continue;
        }
        let end = if ch == '\'' {
            let mut close = idx + ch.len_utf8();
            for (pos, c) in chars.by_ref() {
                close = pos + c.len_utf8();
                if c == '\'' {
                    break;
                }
            }
            while let Some(&(pos, c)) = chars.peek() {
                if c.is_whitespace() || matches!(c, '&' | '|' | ')' | '(') {
                    break;
                }
                close = pos + c.len_utf8();
                chars.next();
            }
            close
        } else {
            let mut end_pos = idx + ch.len_utf8();
            while let Some(&(pos, c)) = chars.peek() {
                if c.is_whitespace() || matches!(c, '&' | '|' | '(' | ')' | '!') {
                    break;
                }
                end_pos = pos + c.len_utf8();
                chars.next();
            }
            end_pos
        };

        let raw_tok = &query[idx..end];
        let is_negated = negated;
        negated = false;
        if is_negated {
            continue;
        }

        let mut core = raw_tok.trim();
        let mut is_prefix = false;
        if let Some(colon) = core.rfind(':') {
            let suffix = &core[colon + 1..];
            let weight_or_prefix = suffix
                .chars()
                .all(|c| c == '*' || matches!(c, 'A' | 'B' | 'C' | 'D' | 'a' | 'b' | 'c' | 'd'));
            if weight_or_prefix && !suffix.is_empty() {
                is_prefix = suffix.contains('*');
                core = &core[..colon];
            }
        }
        let unquoted = core
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .unwrap_or(core);
        if unquoted.is_empty() {
            continue;
        }
        terms.push(QueryTerm {
            raw_lower: unquoted.to_lowercase(),
            folded_lower: fold_diacritics_lower(unquoted),
            is_prefix,
            is_cjk_or_non_ascii: !unquoted.is_ascii(),
        });
    }
    terms
}

fn fold_diacritics_lower(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        for dec in ch.nfd() {
            if !unicode_normalization::char::is_combining_mark(dec) {
                for lc in dec.to_lowercase() {
                    out.push(lc);
                }
            }
        }
    }
    out
}

fn collect_non_ascii_subword_matches(
    doc: &str,
    terms: &[QueryTerm],
    words: &[WordSpan],
    matches: &mut Vec<(usize, usize)>,
    word_term_hits: &mut [Vec<usize>],
) {
    let mut doc_indices: Option<Vec<(usize, char)>> = None;
    for (t_idx, term) in terms.iter().enumerate() {
        if term.raw_lower.is_ascii() || term.raw_lower.is_empty() {
            continue;
        }
        let indexed = doc_indices.get_or_insert_with(|| {
            doc.char_indices()
                .flat_map(|(b, ch)| ch.to_lowercase().map(move |lc| (b, lc)))
                .collect()
        });
        let term_chars: Vec<char> = term.raw_lower.chars().collect();
        if term_chars.len() > indexed.len() {
            continue;
        }
        let mut pos = 0;
        while pos + term_chars.len() <= indexed.len() {
            if indexed[pos..pos + term_chars.len()]
                .iter()
                .zip(&term_chars)
                .all(|((_, dc), tc)| dc == tc)
            {
                let start = indexed[pos].0;
                let next_char_idx = pos + term_chars.len();
                let end = if next_char_idx < indexed.len() {
                    indexed[next_char_idx].0
                } else {
                    doc.len()
                };
                if doc.is_char_boundary(start) && doc.is_char_boundary(end) {
                    matches.push((start, end));
                    for (w_idx, w) in words.iter().enumerate() {
                        if w.start < end && start < w.end && !word_term_hits[w_idx].contains(&t_idx)
                        {
                            word_term_hits[w_idx].push(t_idx);
                        }
                    }
                }
                pos += term_chars.len();
            } else {
                pos += 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &str) -> Value {
        Value::String(v.to_string())
    }

    #[test]
    fn config_stemming_vs_simple_and_null_propagation() {
        assert_eq!(
            eval_pg_ts_headline(&[
                s("Dogs are running swiftly"),
                s("runs"),
                s(""),
                s("english")
            ])
            .unwrap(),
            s("Dogs are <b>running</b> swiftly")
        );
        assert_eq!(
            eval_pg_ts_headline(&[
                s("Dogs are running swiftly"),
                s("runs"),
                s(""),
                s("pg_catalog.simple")
            ])
            .unwrap(),
            s("Dogs are running swiftly")
        );
        assert_eq!(
            eval_pg_ts_headline(&[s("The quick fox"), s("the"), s(""), s("simple")]).unwrap(),
            s("<b>The</b> quick fox")
        );
        assert_eq!(
            eval_pg_ts_headline(&[s("The quick fox"), s("the"), s(""), s("english")]).unwrap(),
            s("The quick fox")
        );
        for null_call in [
            vec![Value::Null, s("fox")],
            vec![s("fox"), Value::Null],
            vec![s("fox"), s("fox"), Value::Null],
            vec![s("fox"), s("fox"), s(""), Value::Null],
        ] {
            assert_eq!(eval_pg_ts_headline(&null_call).unwrap(), Value::Null);
        }
    }

    #[test]
    fn options_highlight_all_windowing_and_fragments() {
        assert_eq!(
            eval_pg_ts_headline(&[
                s("Hello world and rust"),
                s("world & rust"),
                s("StartSel='<<', StopSel='>>'")
            ])
            .unwrap(),
            s("Hello <<world>> and <<rust>>")
        );

        let long_doc =
            "alpha one two three four five six seven eight nine ten eleven twelve alpha end";
        let frag = eval_pg_ts_headline(&[
            s(long_doc),
            s("alpha"),
            s("MinWords=2, MaxWords=4, ShortWord=3, MaxFragments=2, FragmentDelimiter=' | ', StartSel=[, StopSel=]"),
        ])
        .unwrap();
        let Value::String(text) = frag else {
            panic!("expected String");
        };
        assert!(text.contains("[alpha]"), "got `{text}`");
        assert!(text.contains(" | "), "got `{text}`");

        let all = eval_pg_ts_headline(&[
            s(long_doc),
            s("alpha"),
            s("MinWords=2, MaxWords=3, HighlightAll=true, StartSel=<<, StopSel=>>"),
        ])
        .unwrap();
        assert_eq!(
            all,
            s(
                "<<alpha>> one two three four five six seven eight nine ten eleven twelve <<alpha>> end"
            )
        );
    }

    #[test]
    fn rejects_invalid_config_and_invalid_options() {
        assert!(matches!(
            eval_pg_ts_headline(&[s("doc"), s("doc"), s(""), s("nonexistent_cfg")]),
            Err(EvalError::ArgumentValue { position: 4, .. })
        ));
        for bad_opt in [
            "UnknownOpt=1",
            "MinWords=10, MaxWords=10",
            "MaxWords=0",
            "HighlightAll=maybe",
        ] {
            assert!(
                matches!(
                    eval_pg_ts_headline(&[s("doc"), s("doc"), s(bad_opt)]),
                    Err(EvalError::ArgumentValue { position: 3, .. })
                ),
                "expected ArgumentValue for `{bad_opt}`"
            );
        }
    }
}
