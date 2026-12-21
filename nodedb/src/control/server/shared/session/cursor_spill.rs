// SPDX-License-Identifier: BUSL-1.1

//! The row cap a declared cursor's result set must fit inside.
//!
//! `DECLARE ... CURSOR` materializes its whole result set before the cursor
//! exists, so a cap here bounds what one session's cursor retains. A result
//! set past the cap is refused. Dropping the tail instead would hand the
//! client a short cursor it cannot tell from a complete one.

use nodedb_types::error::sqlstate;

/// Default maximum rows one cursor's result set can hold.
pub const DEFAULT_CURSOR_MAX_ROWS: usize = 100_000;

/// A cursor result set larger than the cap allows.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "cursor result set has {row_count} rows, over the {max_rows}-row limit. \
     Narrow the query with WHERE or LIMIT"
)]
pub struct CursorLimitExceeded {
    /// Rows the query produced.
    pub row_count: usize,
    /// Rows a cursor can hold.
    pub max_rows: usize,
}

impl CursorLimitExceeded {
    /// The SQLSTATE pgwire reports for this refusal.
    pub fn sqlstate(&self) -> &'static str {
        sqlstate::PROGRAM_LIMIT_EXCEEDED
    }
}

/// Row cap applied to a declared cursor.
#[derive(Debug, Clone)]
pub struct CursorSpillConfig {
    /// Maximum rows one cursor's result set can hold.
    pub max_in_memory_rows: usize,
}

impl Default for CursorSpillConfig {
    fn default() -> Self {
        Self {
            max_in_memory_rows: DEFAULT_CURSOR_MAX_ROWS,
        }
    }
}

/// Accept a cursor result set only when it fits inside the cap.
///
/// The error names both counts, so a client learns the query was too large
/// rather than reading a truncated set as the whole answer.
pub fn enforce_cursor_limit<Row>(
    rows: Vec<Row>,
    config: &CursorSpillConfig,
) -> Result<Vec<Row>, CursorLimitExceeded> {
    if rows.len() > config.max_in_memory_rows {
        return Err(CursorLimitExceeded {
            row_count: rows.len(),
            max_rows: config.max_in_memory_rows,
        });
    }
    Ok(rows)
}

#[cfg(test)]
#[path = "cursor_spill_tests.rs"]
mod tests;
