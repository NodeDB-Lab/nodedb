// SPDX-License-Identifier: BUSL-1.1

//! One normalized timeseries ingest batch, parsed once.
//!
//! The temporal gate, the declared-column admit and the timestamp stamp all
//! read the one parse a [`ParsedTsBatch`] holds.
//!
//! A row is a line the parser parses. A blank line and a comment line (`#`)
//! are not rows. The parse skips them, and the stamped lines drop them, so
//! the stamped text, the parsed lines and every row count agree.

use super::normalize::NANOS_PER_MILLI;
use crate::engine::timeseries::ilp::{IlpError, IlpLine, ParsedIlpBatch, parse_batch};

/// The parsed rows of one normalized line-protocol batch.
pub(in crate::data::executor) struct ParsedTsBatch<'b> {
    /// Every line of the batch that is neither blank nor a comment.
    parsed: ParsedIlpBatch<'b>,
}

impl<'b> ParsedTsBatch<'b> {
    /// Parse `text`. A malformed line refuses the whole batch.
    pub(in crate::data::executor) fn parse(text: &'b str) -> Result<Self, IlpError> {
        Ok(Self {
            parsed: parse_batch(text)?,
        })
    }

    /// The parsed lines, in batch order.
    pub(in crate::data::executor) fn lines(&self) -> &[IlpLine<'b>] {
        self.parsed.lines()
    }

    /// Each row's source line, trimmed. A row without a timestamp takes
    /// `default_timestamp_ms`, so every replica stores the same instant.
    ///
    /// One stamped line comes from each parsed line, in batch order.
    pub(in crate::data::executor) fn stamp_timestamps(
        &self,
        default_timestamp_ms: i64,
    ) -> Vec<String> {
        self.lines()
            .iter()
            .map(|row| {
                let line = row.raw.trim();
                if row.timestamp_ns.is_some() {
                    line.to_string()
                } else {
                    format!("{line} {}", default_timestamp_ms * NANOS_PER_MILLI)
                }
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "parsed_batch_tests.rs"]
mod tests;
