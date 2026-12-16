// SPDX-License-Identifier: Apache-2.0

//! A `term:*` prefix token in a literal `text_match` query string.

/// Detect trailing `:*` prefix tokens in a literal `text_match` query string.
/// Returns `FtsQuery::Prefix` (or `FtsQuery::And` containing `FtsQuery::Prefix`)
/// so downstream converters refuse the prefix syntax.
pub(super) fn parse_prefix_fts_query(
    query_text: &str,
    fuzzy: bool,
) -> Option<crate::fts_types::FtsQuery> {
    use crate::fts_types::FtsQuery;

    let tokens: Vec<&str> = query_text.split_whitespace().collect();
    if !tokens.iter().any(|tok| tok.ends_with(":*")) {
        return None;
    }
    if tokens.len() == 1 {
        let stem = tokens[0].strip_suffix(":*").unwrap_or(tokens[0]);
        return Some(FtsQuery::Prefix(stem.to_string()));
    }
    let parts = tokens
        .into_iter()
        .map(|tok| match tok.strip_suffix(":*") {
            Some(stem) => FtsQuery::Prefix(stem.to_string()),
            None => FtsQuery::Plain {
                text: tok.to_string(),
                fuzzy,
            },
        })
        .collect();
    Some(FtsQuery::And(parts))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_prefix_fts_query_detects_trailing_prefix_operator() {
        use crate::fts_types::FtsQuery;

        assert_eq!(
            parse_prefix_fts_query("rust:*", false),
            Some(FtsQuery::Prefix("rust".into()))
        );
        assert_eq!(
            parse_prefix_fts_query("rust:* lang", false),
            Some(FtsQuery::And(vec![
                FtsQuery::Prefix("rust".into()),
                FtsQuery::Plain {
                    text: "lang".into(),
                    fuzzy: false,
                },
            ]))
        );
        assert_eq!(parse_prefix_fts_query("rust lang", false), None);
    }
}
