// SPDX-License-Identifier: Apache-2.0

//! PostgreSQL `ts_headline` option string parser and validator.

use crate::expr::EvalError;

pub(super) const HEADLINE_FN: &str = "pg_ts_headline";

/// Parsed PostgreSQL `ts_headline` formatting and windowing options.
pub(super) struct HeadlineOptions {
    pub start_sel: String,
    pub stop_sel: String,
    pub max_words: usize,
    pub min_words: usize,
    pub short_word: usize,
    pub highlight_all: bool,
    pub max_fragments: usize,
    pub fragment_delimiter: String,
}

impl Default for HeadlineOptions {
    fn default() -> Self {
        Self {
            start_sel: "<b>".into(),
            stop_sel: "</b>".into(),
            max_words: 35,
            min_words: 15,
            short_word: 3,
            highlight_all: false,
            max_fragments: 0,
            fragment_delimiter: " ... ".into(),
        }
    }
}

/// Parse a PostgreSQL comma-separated `key = value` headline options string.
pub(super) fn parse_options(raw: &str) -> Result<HeadlineOptions, EvalError> {
    let mut opts = HeadlineOptions::default();
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(opts);
    }

    for (key, value) in split_option_pairs(trimmed)? {
        match key.to_ascii_lowercase().as_str() {
            "startsel" => opts.start_sel = value,
            "stopsel" => opts.stop_sel = value,
            "fragmentdelimiter" => opts.fragment_delimiter = value,
            "maxwords" => opts.max_words = parse_usize_opt("MaxWords", &value, 1)?,
            "minwords" => opts.min_words = parse_usize_opt("MinWords", &value, 1)?,
            "shortword" => opts.short_word = parse_usize_opt("ShortWord", &value, 0)?,
            "maxfragments" => opts.max_fragments = parse_usize_opt("MaxFragments", &value, 0)?,
            "highlightall" => opts.highlight_all = parse_bool_opt(&value)?,
            _ => {
                return Err(option_err(format!("unrecognized option: `{key}`")));
            }
        }
    }

    if !opts.highlight_all && opts.min_words >= opts.max_words {
        return Err(option_err(format!(
            "MinWords ({}) must be less than MaxWords ({})",
            opts.min_words, opts.max_words
        )));
    }
    Ok(opts)
}

fn split_option_pairs(input: &str) -> Result<Vec<(String, String)>, EvalError> {
    let mut pairs = Vec::new();
    let mut rest = input;
    while !rest.is_empty() {
        rest = rest.trim_start();
        let Some(eq_idx) = rest.find('=') else {
            return Err(option_err(format!("expected `key=value` near `{rest}`")));
        };
        let key = rest[..eq_idx].trim();
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(option_err(format!("invalid option name `{key}`")));
        }
        let after_eq = rest[eq_idx + 1..].trim_start();
        let (val, remainder) =
            if let Some(quote) = after_eq.chars().next().filter(|c| *c == '\'' || *c == '"') {
                parse_quoted_value(&after_eq[quote.len_utf8()..], quote)?
            } else if let Some(comma_idx) = after_eq.find(',') {
                (
                    after_eq[..comma_idx].trim().to_string(),
                    &after_eq[comma_idx..],
                )
            } else {
                (after_eq.trim().to_string(), "")
            };
        pairs.push((key.to_string(), val));

        let tail = remainder.trim_start();
        if tail.is_empty() {
            break;
        }
        let Some(after_comma) = tail.strip_prefix(',') else {
            return Err(option_err(format!("unexpected trailing text `{tail}`")));
        };
        if after_comma.trim().is_empty() {
            return Err(option_err("trailing comma in options".into()));
        }
        rest = after_comma;
    }
    Ok(pairs)
}

fn parse_quoted_value(after_open: &str, quote: char) -> Result<(String, &str), EvalError> {
    let mut out = String::new();
    let mut iter = after_open.char_indices();
    while let Some((idx, ch)) = iter.next() {
        if ch == quote {
            let next_pos = idx + ch.len_utf8();
            if after_open[next_pos..].starts_with(quote) {
                out.push(quote);
                iter.next();
                continue;
            }
            return Ok((out, &after_open[next_pos..]));
        }
        out.push(ch);
    }
    Err(option_err("unterminated quoted option value".into()))
}

fn parse_usize_opt(name: &str, value: &str, min: usize) -> Result<usize, EvalError> {
    let parsed: isize = value
        .trim()
        .parse()
        .map_err(|_| option_err(format!("invalid integer `{value}` for {name}")))?;
    if parsed < min as isize {
        return Err(option_err(format!(
            "{name} must be at least {min}, got {parsed}"
        )));
    }
    Ok(parsed as usize)
}

fn parse_bool_opt(value: &str) -> Result<bool, EvalError> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "t" | "yes" | "y" | "on" | "1" => Ok(true),
        "false" | "f" | "no" | "n" | "off" | "0" => Ok(false),
        _ => Err(option_err(format!(
            "invalid boolean `{value}` for HighlightAll"
        ))),
    }
}

fn option_err(reason: String) -> EvalError {
    EvalError::ArgumentValue {
        function: HEADLINE_FN,
        position: 3,
        reason,
    }
}
