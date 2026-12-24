// SPDX-License-Identifier: Apache-2.0

//! Parse maintenance: ANALYZE, COMPACT, SHOW COMPACTION STATUS, SHOW STORAGE.

use crate::ddl_ast::statement::{ClusterStmt, NodedbStatement};
use crate::error::SqlError;

pub(super) fn try_parse(
    _upper: &str,
    _parts: &[&str],
    trimmed: &str,
) -> Option<Result<NodedbStatement, SqlError>> {
    let clean = trimmed.trim().trim_end_matches(';').trim();
    let tokens: Vec<&str> = clean.split_whitespace().collect();
    let upper_tokens: Vec<String> = tokens.iter().map(|t| t.to_ascii_uppercase()).collect();
    let upper_refs: Vec<&str> = upper_tokens.iter().map(String::as_str).collect();

    let stmt = match upper_refs.as_slice() {
        ["ANALYZE"] => ClusterStmt::Analyze { collection: None },
        ["ANALYZE", _] => ClusterStmt::Analyze {
            collection: Some(tokens[1].to_string()),
        },
        ["COMPACT", _] => ClusterStmt::Compact {
            collection: tokens[1].to_string(),
        },
        ["SHOW", "COMPACTION", "STATUS"] => ClusterStmt::ShowCompactionStatus,
        ["SHOW", "STORAGE"] => ClusterStmt::ShowStorage { collection: None },
        ["SHOW", "STORAGE", _] => ClusterStmt::ShowStorage {
            collection: Some(tokens[2].to_string()),
        },
        _ => return None,
    };
    Some(Ok(NodedbStatement::Cluster(stmt)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str) -> Option<Result<NodedbStatement, SqlError>> {
        let trimmed = sql.trim();
        let upper = trimmed.to_uppercase();
        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        try_parse(&upper, &parts, trimmed)
    }

    #[test]
    fn exact_maintenance_commands_strip_trailing_semicolon() {
        assert_eq!(
            parse("ANALYZE users;"),
            Some(Ok(NodedbStatement::Cluster(ClusterStmt::Analyze {
                collection: Some("users".into()),
            })))
        );
        assert_eq!(
            parse("COMPACT orders;"),
            Some(Ok(NodedbStatement::Cluster(ClusterStmt::Compact {
                collection: "orders".into(),
            })))
        );
        assert_eq!(
            parse("SHOW COMPACTION STATUS;"),
            Some(Ok(NodedbStatement::Cluster(
                ClusterStmt::ShowCompactionStatus
            )))
        );
        assert_eq!(
            parse("SHOW STORAGE items;"),
            Some(Ok(NodedbStatement::Cluster(ClusterStmt::ShowStorage {
                collection: Some("items".into()),
            })))
        );
    }

    #[test]
    fn prefix_or_extra_tokens_are_not_matched() {
        assert!(parse("ANALYZE_FOO").is_none());
        assert!(parse("ANALYZE a b").is_none());
        assert!(parse("COMPACT").is_none());
        assert!(parse("COMPACT a b").is_none());
        assert!(parse("SHOW COMPACTION STUFF").is_none());
        assert!(parse("SHOW COMPACTION STATUS EXTRA").is_none());
        assert!(parse("SHOW STORAGE_ENGINE").is_none());
        assert!(parse("SHOW STORAGE a b").is_none());
    }
}
