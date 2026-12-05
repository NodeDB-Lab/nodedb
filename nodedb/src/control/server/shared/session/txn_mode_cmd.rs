// SPDX-License-Identifier: BUSL-1.1

//! Parser and classifier for `SET TRANSACTION` and
//! `SET SESSION CHARACTERISTICS AS TRANSACTION` commands.

use nodedb_types::strip_prefix_ascii_case_insensitive;

/// Outcome of classifying a `SET TRANSACTION` / `SET SESSION CHARACTERISTICS` command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransactionCmd {
    /// `READ ONLY` — enforce read-only access.
    SetReadOnly,
    /// `READ WRITE` — allow read-write access.
    SetReadWrite,
    /// `ISOLATION LEVEL SERIALIZABLE | REPEATABLE READ | READ COMMITTED | READ UNCOMMITTED`.
    /// Accepted, and the transaction runs serializable.
    AcceptIsolation,
    /// An unknown isolation level or option — reject with SQLSTATE 0A000.
    RejectIsolation(String),
}

/// Parse a `SET TRANSACTION ...` or `SET SESSION CHARACTERISTICS ...` statement.
///
/// Returns `Some((is_session_characteristics, cmd))` when the SQL leads with one
/// of those prefixes, or `None` for any other `SET` statement.
pub fn parse_transaction_cmd_sql(sql: &str) -> Option<(bool, TransactionCmd)> {
    let trimmed = sql.trim();
    let is_session = strip_prefix_ascii_case_insensitive(trimmed, "SET SESSION CHARACTERISTICS")
        .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace));
    let is_txn = !is_session
        && strip_prefix_ascii_case_insensitive(trimmed, "SET TRANSACTION")
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(char::is_whitespace));
    if !is_session && !is_txn {
        return None;
    }
    let upper = trimmed.to_ascii_uppercase();
    Some((is_session, classify_transaction_cmd(&upper, trimmed)))
}

/// Classify a `SET TRANSACTION` or `SET SESSION CHARACTERISTICS` SQL statement.
///
/// `upper` must be `sql.to_ascii_uppercase()` (or `to_uppercase()`). `sql` is
/// the original text, used for error messages.
pub fn classify_transaction_cmd(upper: &str, sql: &str) -> TransactionCmd {
    // Check ISOLATION LEVEL before READ ONLY / READ WRITE so that
    // `READ UNCOMMITTED` or `READ COMMITTED` never misclassifies.
    if upper.contains("ISOLATION LEVEL") {
        let named = [
            "SERIALIZABLE",
            "REPEATABLE READ",
            "READ COMMITTED",
            "READ UNCOMMITTED",
        ]
        .iter()
        .any(|level| upper.contains(level));
        if named {
            return TransactionCmd::AcceptIsolation;
        }
        return TransactionCmd::RejectIsolation(format!(
            "unsupported SET TRANSACTION option: {}",
            sql.split_whitespace().skip(2).collect::<Vec<_>>().join(" ")
        ));
    }

    if upper.contains("READ ONLY") {
        return TransactionCmd::SetReadOnly;
    }
    if upper.contains("READ WRITE") {
        return TransactionCmd::SetReadWrite;
    }

    TransactionCmd::RejectIsolation(format!(
        "unsupported SET TRANSACTION option: {}",
        sql.split_whitespace().skip(2).collect::<Vec<_>>().join(" ")
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinguishes_transaction_from_session_characteristics() {
        assert_eq!(
            parse_transaction_cmd_sql("SET TRANSACTION READ ONLY"),
            Some((false, TransactionCmd::SetReadOnly))
        );
        assert_eq!(
            parse_transaction_cmd_sql("set session characteristics as transaction read only"),
            Some((true, TransactionCmd::SetReadOnly))
        );
        assert_eq!(
            parse_transaction_cmd_sql("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"),
            Some((true, TransactionCmd::SetReadWrite))
        );
        assert_eq!(
            parse_transaction_cmd_sql("SET default_transaction_read_only = on"),
            None
        );
    }
}
