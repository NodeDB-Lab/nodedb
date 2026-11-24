// SPDX-License-Identifier: Apache-2.0

//! Refusals of a write that sets valid time the wrong way.

/// A write refused because of how it sets valid time or system time.
///
/// Every message names the collection and the fix. A column refusal also
/// names the column.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ValidTimeWriteError {
    /// A write names `_ts_system`. The server stamps it at commit.
    #[error(
        "column `_ts_system` of collection '{collection}' is stamped by the server at \
         commit; remove it from the write"
    )]
    SystemColumn { collection: String },

    /// A write names a valid-time column on a collection without valid time.
    #[error(
        "column `{column}` needs a bitemporal collection, and '{collection}' was not \
         created WITH (bitemporal = true); remove the column or write to a bitemporal \
         collection"
    )]
    NotBitemporal { collection: String, column: String },

    /// An INSERT row sets the end of validity with no start.
    #[error(
        "column `_ts_valid_until` is set without `_ts_valid_from` in a row inserted into \
         '{collection}'; set `_ts_valid_from` in the same row"
    )]
    UntilWithoutFrom { collection: String },

    /// The two bounds leave no instant inside the interval.
    #[error(
        "columns `_ts_valid_from` = {from_ms} and `_ts_valid_until` = {until_ms} on \
         '{collection}' give an empty interval; `_ts_valid_from` must be less than \
         `_ts_valid_until`"
    )]
    EmptyInterval {
        collection: String,
        from_ms: i64,
        until_ms: i64,
    },

    /// A valid-time column is given a value of a kind that is not a time.
    #[error(
        "column `{column}` of '{collection}' takes a time, got {found}; write BIGINT \
         milliseconds since the Unix epoch, a TIMESTAMP literal or an ISO-8601 string"
    )]
    NotATime {
        collection: String,
        column: String,
        found: String,
    },

    /// A valid-time column is given a string that spells no ISO-8601 instant.
    #[error(
        "column `{column}` of '{collection}' takes a time, and '{text}' is not an \
         ISO-8601 instant; write it like '2024-01-15T00:00:00Z' or as BIGINT milliseconds"
    )]
    BadTimeString {
        collection: String,
        column: String,
        text: String,
    },

    /// The target or statement form carries no valid-time interval.
    #[error(
        "column `{column}` of '{collection}' cannot be set by {write}; remove \
         `_ts_valid_from` and `_ts_valid_until` from the statement"
    )]
    UnsupportedTarget {
        collection: String,
        column: String,
        write: &'static str,
    },

    /// A plan carries a different number of intervals than rows.
    #[error(
        "the write plan for '{collection}' carries {intervals} valid-time intervals for \
         {rows} rows; re-plan the statement"
    )]
    IntervalCountMismatch {
        collection: String,
        rows: usize,
        intervals: usize,
    },

    /// A write statement carries a temporal read clause.
    #[error(
        "{statement} on '{target}' does not take a temporal clause such as FOR VALID_TIME, \
         FOR SYSTEM_TIME or AS OF; remove the clause and set `_ts_valid_from` / \
         `_ts_valid_until` in the written row"
    )]
    TemporalClause {
        statement: &'static str,
        target: String,
    },

    /// A statement names `UNTIL` with no `VALID_TIME`.
    #[error(
        "{statement} on '{target}': UNTIL needs VALID_TIME <from>; write \
         VALID_TIME <from> UNTIL <until>"
    )]
    ClauseUntilWithoutFrom {
        statement: &'static str,
        target: String,
    },

    /// A `VALID_TIME ... UNTIL ...` clause leaves no instant inside the
    /// interval.
    #[error(
        "{statement} on '{target}': VALID_TIME {from_ms} UNTIL {until_ms} is empty; UNTIL \
         must be after VALID_TIME"
    )]
    ClauseEmptyInterval {
        statement: &'static str,
        target: String,
        from_ms: i64,
        until_ms: i64,
    },

    /// A `VALID_TIME` or `UNTIL` clause is given a value that is not a time.
    #[error(
        "{statement} on '{target}': {clause} takes a time, got {found}; write BIGINT \
         milliseconds since the Unix epoch, a TIMESTAMP literal or an ISO-8601 string"
    )]
    ClauseNotATime {
        statement: &'static str,
        target: String,
        clause: &'static str,
        found: String,
    },

    /// A `VALID_TIME` or `UNTIL` clause is given a string that spells no
    /// ISO-8601 instant.
    #[error(
        "{statement} on '{target}': {clause} takes a time, and '{text}' is not an \
         ISO-8601 instant; write it like '2024-01-15T00:00:00Z' or as BIGINT milliseconds"
    )]
    ClauseBadTimeString {
        statement: &'static str,
        target: String,
        clause: &'static str,
        text: String,
    },
}
